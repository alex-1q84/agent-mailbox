# FIXES：这套核心在上游基础上修的 11 个缺陷

每一条都是**实测炸出来的**，不是推演。保留它们的原始现场，别"顺手简化"回去。

编号是**全局引用键**：`core/`、`tests/`、PR 标题都会写 `FIX#N`。新增条目只能往后取号，
**不要重排既有编号**（2026-12-10 撞过一次：#9 被占用后，守卫那条原想用 #9、自环那条代码里已写 #10）。

## FIX#1 校验白名单漏字段（致命）

上游 `validate_message` 的字段白名单里没有 `in_reply_to` / `subject` / `source`。后果：回信到了服务端
`in_reply_to` 被丢掉 → 守卫的第 1 条判据永远为空 → 只能靠 `#r` 和 `status` 兜着；某些对端两者都不发，
就退化成无限乒乓。**白名单必须包含协议里的每个字段。**

## FIX#2 seen 命中但 spool 已被建出

`seen/` 里已有同名墓碑、而 `spool/` 里那条是上一步 `link` 刚建的。上游把这个当成"新信"，导致重复落盘。
正确：**seen 或 spool 任一命中都算 duplicate**，并把已落在 spool 的那份收回。

## FIX#3 重启补偿找不到回信本体

上游 `mark_reply_pending` 只写 `msg_id`，重启后 `redeliver_pending` 去 `processed/<safe>.json` 里
找一个**从没写过的字段**，于是永远补投失败、静默丢回信。正确：**把回信信封本体一起写进标记**。

## FIX#4 心跳"一认领就发" + worker_alive 谎报

上游在 `_process` 开头发完 `seq=1` 就再也不发；同时 `adapter_timeout_s(300) > WORKER_STALE_S(120)`，
一个长任务跑过两分钟，`/health` 就会报 `worker_alive=false` —— 运维面在说谎。正确：处理期持续保活，
且 `worker_alive` 由真实心跳时间戳推导。

## FIX#5 排队心跳调用不存在的方法

上游 `Handler` 用 `threading.Timer` 调 `Worker.queued_heartbeat`，但 `Worker` 上**没有这个方法**，
于是每个 `POST /msg` 都在线程里抛 `AttributeError`（响应已发出，所以测试看不出来）。

## FIX#6 卡死的适配器拖死整条队列

`ThreadPoolExecutor(max_workers=1)` 里一个卡死的适配器会把后面所有来信堵住，且超时后线程杀不掉。
正确：超时只结案（返回 `failed/adapter_timeout`），**线程池必须可重建**，避免毒化后续消息。

## FIX#7 回信寄回自己（致命）

回信目的地址必须是**来信方给的 `reply_to`**，不是回信信封里自己的 `reply_base`，也不是"缺省就用自己的"。
配错的表现：对端永远等不到终态，自己给自己发信 → 乒乓。标记里也要存目的地址（重启补偿同理）。

## FIX#8 `threading.Timer` 不接受 `daemon` 关键字

`Timer.__init__` 只有 `interval / function / args / kwargs`。写 `Timer(..., daemon=True)` 会在
**每个请求**上抛 `TypeError`。正确：先建对象再 `t.daemon = True`。

## FIX#9 回信被静默吞掉：答案无人可读（致命）

铁律「回信不处理、不产生终态」防住了乒乓，但实现只做了 `finish()` —— 回信进 `processed/`
就结束，**任何 client adapter 都拿不到**。于是协议宣称「答案是一条独立消息投回 `reply_to`」，
而这条消息到了以后没有任何被读的可能：`noop` 收不到答案，`pi_cli` / `alma_cli` 也不会被叫醒。
症状极隐蔽 —— 发信方看到 `ack:stored`、收信方日志一切正常，只是**永远没人回话**。
2026-12-10 Cindy ↔ 小八 实测：小八答了，Cindy 只能在 `processed/` 里考古才看到答案。

正确：命中铁律时**额外**把回信镜像到 `data/replies.jsonl`（追加一行 + fsync，写失败只记日志）。
铁律本身一个字不改：不叫醒 agent、不发回信、不产生终态。可见性与「不回转」是两件事，
把后者实现成「连人也不让看」是把防御做成了失明。

## FIX#10 `reply_to` 指向自己会把自己变成放大器

对端把 `reply_to` 写成本端地址时，`_deliver` 的回落让「回他」变成「回自己」：每条来信都会多出
2 条回信（`seq:0` 心跳 + `seq:2` 终态）又投回本队列，而 worker 是单线程串行 dispatch（一封几十秒），
一次 14 条一致性用例就能把 `pending` 从 0 涨到 34、排十几分钟（2026-12-02 23:08 实测）。

正确：来信的 `reply_to` 指向本端 `reply_base` 时告警并按「没有回信地址」处理（终态留本地、不进
`undelivered`）；`_deliver` 的目的地址只认调用方传入的地址，**删掉**回落到
`envelope["reply_to"]`（那是回信信封自己的地址）这条路径。合并在 PR #2（`c3921ec`），回归用例
`tests/test_self_reply.py`；`undelivered` 口径随之定死：只算「给了地址但投不出去」。

## FIX#11 守卫只堵了处理入口，没堵心跳和补投

铁律第 1 版只写在 `_process` 开头。实测（2026-12-02 21:20）：一条 `msg_id=<x>#r1` 的链式信投进来时
worker 正忙，它在 `spool/` 里躺了 90 秒；`heartbeat_s` 一到，`queued_heartbeat` 的 Timer **绕过
`_process`** 往对端给的死地址投了两次。等 worker 空下来认领它，守卫才生效——日志上看起来像"守卫没用"，
其实是另一个出口没判。

还有第二处：`mark_reply_pending` 当时不分 final，于是这条心跳留下的标记在下次重启时被
`redeliver_pending` 又重投一遍。

正确：

- 判据抽成一个函数（`is_reply_envelope`），**直接判两处**：`_process` 入口、`queued_heartbeat` 开头；
  另有一处**前置门**：`_handle_msg` 对回信连排队 Timer 都不挂（`is_new and not is_reply_envelope`）。
- **处理心跳（`_start_ticker`）没有独立判据**：ticker 只在入口守卫放行之后才启动，靠同一封 env
  连带覆盖。功能等价，但它是间接覆盖而不是独立一层 —— 改顺序时要想到这一点（小八 2026-12-10 评审指出）。
- 第四个出口（重启补偿）用的是**另一层等价判据**，不是同一个函数：`reply-pending` **只给终态挂**，
  `redeliver_pending` 再兜一层 —— `in_reply_to` 含 `#r` 或 `final` 不为真 → 清标记、不投。
  改判据时别以为改了 `is_reply_envelope` 就全覆盖了。

验收：`msg_id=<x>#r1` + `in_reply_to=<y>` + `reply_to=http://127.0.0.1:9/msg`（死地址）→
日志只有一行 `recorded reply`，`grep -c "reply attempt"` 为 0，`undelivered` 不变。

---

## 另一类坑（不在代码里，但同样致命）

- **同一文件两个写入者**：19:29 带守卫的版本被 19:50 另一次重写覆盖，服务未重启 → 内存有守卫、磁盘没有 →
  下次重启即回滚。**跨主机协作，一个文件只能有一个写入者。**
- **判断"某条规则是否生效"必须用新触发的一次实验**：拿历史残留日志（旧 pending 补投的重试）当证据，
  会把"旧的失败"读成"新规则失效"。
- **`__import__("pkg.mod")` 返回顶层包**：适配器按 `module:func` 加载时必须用 `importlib.import_module`。

## FIX#12 带 status 却没有上下文引用 = 一封「不知道在回什么」的信

新增终态（`accepted` / `skipped`）之前，这个问题只影响边上；加上新值之后它就致命了：
1.5 老端的 `REPLY_STATUSES` 只认 `replied/failed/still_working/delivery_failed`，
一封**只有 `status="accepted"`**、既无 `in_reply_to`、`msg_id` 也不含 `#r` 的信，
三条守卫判据**全部落空** → 被当成普通来信交给 adapter（2026-12-10 小八在沙箱实测）。

正确：收信端在落盘前拒收 —— `400 bad_status_without_ref`。
这种信封在任何版本的协议里都没有合法语义，所以「更严」不会破坏互通。
验收：`tests/test_thread_field.py` 第 6 组（含两条对照：带 `in_reply_to` 的必须放行、无 status 的正文必须放行）。

## FIX#13 同 msg_id 不同内容被静默当成重试

`duplicate` 的语义是「同一封信又到了一次」，可它同时也吞掉了「**同一个 msg_id 被另一条消息复用**」。
终态扩到 `accepted` 之后这个坑变得会咬人：`accepted` 占掉一个 seq，真答案若复用同一 `msg_id`，
对端只回 `ack=duplicate`，答案**静默消失**，`replies.jsonl` 里只剩 `accepted` 那行
（2026-12-10 小玛探针实测）。

正确：重投**完全相同**的内容 = 正常重试，安静返回 `duplicate`；
`msg_id` 相同但 `text` 或 `status` 变了 = **撞号** → 保留先到的那份，后来者存 `undelivered/`
（`reason: duplicate_msg_id_conflict`）、打 WARNING、ACK 里带 `conflict: true`。
再配一条协议规则：`accepted` 之后的真答案必须是**新 msg_id**，禁止复用 `#r<seq>`。

验收：`tests/test_thread_field.py` 第 6b 组（同内容重投不得报 conflict；换内容必须报且落盘）。
