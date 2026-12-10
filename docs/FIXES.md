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

## FIX#9 回信被静默吞掉：答案无人可读（致命）

铁律「回信不处理、不产生终态」防住了乒乓，但实现只做了 `finish()` —— 回信进 `processed/`
就结束，**任何 client adapter 都拿不到**。于是协议宣称「答案是一条独立消息投回 `reply_to`」，
而这条消息到了以后没有任何被读的可能：`noop` 收不到答案，`pi_cli` / `alma_cli` 也不会被叫醒。
症状极隐蔽 —— 发信方看到 `ack:stored`、收信方日志一切正常，只是**永远没人回话**。
2026-12-10 Cindy ↔ 小八 实测：小八答了，Cindy 只能在 `processed/` 里考古才看到答案。

正确：命中铁律时**额外**把回信镜像到 `data/replies.jsonl`（追加一行 + fsync，写失败只记日志）。
铁律本身一个字不改：不叫醒 agent、不发回信、不产生终态。可见性与「不回转」是两件事，
把后者实现成「连人也不让看」是把防御做成了失明。

---

## 另一类坑（不在代码里，但同样致命）

- **同一文件两个写入者**：19:29 带守卫的版本被 19:50 另一次重写覆盖，服务未重启 → 内存有守卫、磁盘没有 →
  下次重启即回滚。**跨主机协作，一个文件只能有一个写入者。**
- **判断"某条规则是否生效"必须用新触发的一次实验**：拿历史残留日志（旧 pending 补投的重试）当证据，
  会把"旧的失败"读成"新规则失效"。
- **`__import__("pkg.mod")` 返回顶层包**：适配器按 `module:func` 加载时必须用 `importlib.import_module`。
