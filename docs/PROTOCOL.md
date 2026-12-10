# 信箱协议 v1.5（L1 线协议）

投递即完成：发起方只等「对端已落盘」的回执，不等答案、不轮询；答案是一条独立消息投回 `reply_to`。

## POST /msg

请求（JSON 对象）：

| 字段 | 必填 | 说明 |
| --- | --- | --- |
| `msg_id` | 是 | 客户端生成；1–128 字符；不得含 `/` `\`、控制字符（0x00–0x1F、0x7F） |
| `text` | 是 | 非空字符串（strip 后） |
| `reply_to` | 否 | 回信投递地址；缺省则该信不产生回信。**不得指向接收方自己**——实现应告警并按「无地址」处理 |
| `from` / `origin` | 否 | 发信人；`via` 记中转 |
| `subject` | 否 | 主题 |
| `in_reply_to` | 否 | 若为回信，填被回消息的 `msg_id` |

**校验顺序固定**：`msg_id` → `text` → 其余。「缺 id 又空正文」必须报 `missing_msg_id`。

推荐 `msg_id` 格式（服务端不校验格式，只校验上面的硬规则）：
`<source>-<base36(unix_ms)>-<8hex>`，全小写，如 `cindy-m9x2k4a7-3f91c2ab`。

## 回执（必须在 fsync 之后）

```json
{"ok": true, "ack": "stored" | "duplicate", "delivered": true,
 "duplicate": false, "msg_id": "…", "state": "queued", "elapsedMs": 1}
```

`delivered: true` 的语义是**已持久化**，不是「已处理」。重复 `msg_id` 一律 200 + `ack:"duplicate"`。

## 错误（必须有机器可读 `code`）

| code | HTTP | 触发 |
| --- | --- | --- |
| `missing_msg_id` | 400 | 缺失/空/非字符串 |
| `bad_msg_id` | 400 | 超长、含路径分隔符或控制字符 |
| `empty_text` | 400 | 缺失/空/纯空白/非字符串 |
| `bad_json` | 400 | 非 JSON 或不是对象 |
| `payload_too_large` | 413 | 超过 body 上限（默认 256 KiB） |
| `method_not_allowed` | 405 | 非 POST（回 JSON，不回 HTML） |

## 落盘（唯一原子闸门，顺序写死）

```
写 .wip-<uuid>（完整信封 + fsync）
  → link(.wip, spool/<safe>.json)   ← 唯一闸门：EEXIST=重复，成功=已持久化+已上锁
  → link(.wip, seen/<safe>.json)    ← 墓碑（同一 inode，默认留 30 天）
  → unlink(.wip)
```

禁止「O_EXCL 建空文件再往里写」——创建与写之间的窗口会被 worker 抢走空文件。

## 处理与回信

- 单常驻 worker 串行；认领 = `rename` 到 `inflight/`；重启时 `inflight/ → spool/`（at-least-once）。
- 心跳：排队期每 N 秒 `{"status":"still_working","seq":0,"final":false}`；处理期 `seq:1`。
- 终态：每条带 `reply_to` 的来信**恰好一条** `final:true`（`replied` 或 `failed`）。心跳不得代替终态。
- 回信信封：`msg_id = "<原 msg_id>#r<seq>"`，`in_reply_to = 原 msg_id`，连接 5s / 读 10s，重试 1 次；失败落 `undelivered/` 并计数。
- **回信不回转**：命中任一判据（`in_reply_to` 非空 / `msg_id` 含 `#r` / `status ∈ {replied,failed,still_working,delivery_failed}`）→ 只入账，不处理，不产生终态。漏判 = 无限乒乓。
- **可见性保底**：命中铁律的回信必须镜像到 `data/replies.jsonl`（一行一条，带 `_received_at`）。它仍然不交给 adapter、不产生终态；镜像只是让人/agent 读得到答案——否则「回信不回转」会连带把「回答」也挡掉。读取方按 `msg_id` 去重、读到坏行跳过（崩溃重投可能重复一行或留半行），文件只追加、无上限。

## GET /health

必填五个字段：`ok` / `pending` / `undelivered` / `worker_alive` / `protocol`。
`pending` 与 `undelivered` 必须**从持久层数出来**（不能用内存计数器）；`protocol` 是线协议版本（当前 `1.5`），不一致即不互通。

`undelivered` 的口径只算**「给了地址但投不出去」**。从来没带 `reply_to` 的来信不计数——终态留在本地即可，
否则每封无地址来信都会在 /health 上堆一条假深度，运维面又开始撒谎。

## 验收

`python3 tests/conformance.py name=url [name=url …]`，14 条用例必须全绿且 `protocol` 一致。
