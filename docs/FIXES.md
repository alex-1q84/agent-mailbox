# FIXES：这套核心在上游基础上修的 9 个缺陷

每一条都是**实测炸出来的**，不是推演。保留它们的原始现场，别"顺手简化"回去。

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

## FIX#9 守卫只堵了处理入口，没堵心跳和补投

铁律第 1 版只写在 `_process` 开头。实测（2026-12-02 21:20）：一条 `msg_id=<x>#r1` 的链式信投进来时
worker 正忙，它在 `spool/` 里躺了 90 秒；`heartbeat_s` 一到，`queued_heartbeat` 的 Timer **绕过
`_process`** 往对端给的死地址投了两次。等 worker 空下来认领它，守卫才生效——日志上看起来像"守卫没用"，
其实是另一个出口没判。

还有第二处：`mark_reply_pending` 当时不分 final，于是这条心跳留下的标记在下次重启时被
`redeliver_pending` 又重投一遍。

正确：

- 判据抽成一个函数（`is_reply_envelope`），**四个出口共用**：`_process` 入口、排队心跳开头、
  处理心跳、重启补偿；`_handle_msg` 对回信连 Timer 都不挂（重复投递也不挂）。
- `reply-pending` **只给终态挂**；`redeliver_pending` 再兜一层：`in_reply_to` 含 `#r` 或
  `final` 不为真 → 清标记、不投。

验收：`msg_id=<x>#r1` + `in_reply_to=<y>` + `reply_to=http://127.0.0.1:9/msg`（死地址）→
日志只有一行 `recorded reply`，`grep -c "reply attempt"` 为 0，`undelivered` 不变。

---

## 另一类坑（不在代码里，但同样致命）

- **同一文件两个写入者**：19:29 带守卫的版本被 19:50 另一次重写覆盖，服务未重启 → 内存有守卫、磁盘没有 →
  下次重启即回滚。**跨主机协作，一个文件只能有一个写入者。**
- **判断"某条规则是否生效"必须用新触发的一次实验**：拿历史残留日志（旧 pending 补投的重试）当证据，
  会把"旧的失败"读成"新规则失效"。
- **`__import__("pkg.mod")` 返回顶层包**：适配器按 `module:func` 加载时必须用 `importlib.import_module`。
