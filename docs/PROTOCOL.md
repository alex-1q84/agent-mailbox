# 信箱协议 v1.5（L1 线协议）

投递即完成：发起方只等「对端已落盘」的回执，不等答案、不轮询；答案是一条独立消息投回 `reply_to`。

## POST /msg

请求（JSON 对象）：

| 字段 | 必填 | 说明 |
| --- | --- | --- |
| `msg_id` | 是 | 客户端生成；1–128 字符；不得含 `/` `\`、控制字符（0x00–0x1F、0x7F） |
| `text` | 是 | 非空字符串（strip 后） |
| `reply_to` | 否 | 回信投递地址；缺省则该信不产生回信。**不得指向接收方自己**——实现应告警并按「无地址」处理 |
| `from` | 否 | 发信人（这一跳） |
| `origin` | 否 | **最初发话的人/agent**（可能是「海」）。多跳时保持不变，便于判授权 |
| `via` | 否 | 中转链，逐跳追加（如 `xiaoba>alma`） |
| `subject` | 否 | 主题 |
| `in_reply_to` | 否 | 若为回信，填被回消息的 `msg_id` |
| `thread` | 否 | **会话链标识**（issue #10）。缺省时收信端必须推导：有 `in_reply_to` 就继承父信，否则等于自己的 `msg_id`。与 `msg_id` 同规则（1–128，无 `/` `\` 与控制字符）。**不参与 `seen/` 去重键** |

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
| `bad_thread` | 400 | `thread` 超长或含禁用字符 |
| `bad_final` | 400 | `final` 既不是布尔、也不是 `"true"`/`"false"` 字符串 |
| `bad_seq` | 400 | `seq` 不是非负整数（布尔不算整数） |
| `bad_status_without_ref` | 400 | 带已知 `status`，却既无 `in_reply_to`、`msg_id` 也不含 `#r` —— 「自称是回信却不知道在回什么」 |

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
- 心跳只有两档、**各一条**（`(msg_id, seq)` 是去重键，写"每 N 秒循环发"会和去重键打架）：
  排队期 `seq:0`（已 ack 未认领；认领得快就根本不发）、处理期 `seq:1`（超过 `heartbeat_s` 才补）。
  长任务中途最多多一条 `seq:1`，这是已知取舍。
- 终态：每条带 `reply_to` 的来信**恰好一条** `final:true`。值域（issue #11）：

  | status | 语义 |
  | --- | --- |
  | `replied` | 这是**答案** |
  | `failed` | 没答成、不应再等；必带 `reason` |
  | `accepted` | **已交给 agent，它会回或会自己决定不回。这不是答案。** |
  | `skipped` | agent 主动决定不处理；必带 `reason` |

  硬约束：`accepted` 不得用来掩盖失败（交付不了必须报 `failed`）；
  `accepted` 之后必须有下文（一条带 `in_reply_to` 的普通消息，或 `skipped`）；
  `skipped` 必须是主动发出的动作，**不许沉默**。心跳不得代替终态。
- **留痕三动作（issue #17）**：`accepted` 之后「有人做了决定」这件事必须被显式记录，
  且**由做决定的那一次调用原子完成**（`bin/mailbox` 的 `reply` / `skip` / `ack`）：

  | 动作 | 发什么 | 本地 |
  | --- | --- | --- |
  | `reply` | 一条**普通消息**（新 `msg_id` + `in_reply_to` + `thread`） | 清 `accepted/` 标记 |
  | `skip` | 一条 `status: skipped` 终态，**必带 `reason`** | 清标记 |
  | `ack` | **不发任何消息** | 清标记 |

  `ack` 是给「来信没要求回答」的那一类用的（比如通知型的信）：既不欠答案，也不该报 overdue。
  **没有 `ack`，`accepted_unread` 会永远降不下来**，那个数本来是用来证明「没人撒谎」的。

- **定时器永远不许写 `skipped`**。超时只写 `escalations.jsonl` 告警、进 `accepted_unread` 计数；
  把超时翻成 `skipped` 就是「日志说处理完了、其实没人看」——FIX#9 的同一形态。
  `skipped` 的语义是「有人看过、并决定不答」，只能由人/agent 主动发起。

- `accepted` / `skipped` 的回信信封**必须**带 `in_reply_to`（或 `#r` 形态的 `msg_id`）——
  不能指望 `status` 判据兜底：在 1.5 老端，`status` 判据对这两个新值是**死的**（2026-12-10 小八实测）。
- **seq 归属（写死，别各写各的）**：`#r0` = 排队心跳、`#r1` = 处理心跳、`#r2` = **唯一的那条终态**
  （`replied` / `failed` / `accepted` / `skipped` 都占 `#r2`）。
  **`accepted` 之后真正的答案必须是一条新消息**（新的 `msg_id` + `in_reply_to = 原信`），
  **禁止复用 `#r<seq>`** —— 复用会被对端当成重复投递，答案静默丢失
  （2026-12-10 小玛探针实测：`accepted` 占掉 seq 后，真答案复用同一 `msg_id` 只拿到 `ack=duplicate`）。
- **同 `msg_id` 但内容不同 = 撞号**：收信端保留先到的那份，把后来的存进 `undelivered/`
  （`reason: duplicate_msg_id_conflict`）、打 WARNING，并在 ACK 里带 `conflict: true`。
  重投**完全相同**的内容仍按正常重试静默返回 `duplicate`。
- **回信信封必须保留的字段（issue #14）**：`status`、`seq`（非负整数）、`final`（布尔）、
  `reason`（`failed`/`skipped` 必填）、`origin`/`via`（来源链）、`thread`、`in_reply_to`。
  这些字段之前被收信端的白名单丢掉，导致 `replies.jsonl` 的镜像里 `final`/`seq` 永远为空、
  `skipped` 的 `reason` 收不到、门铃里 `origin=-` —— **消费方只能去猜，而这一整轮改造的目标就是别让人猜**。
  收信端必须按上表校验类型并把它们原样带入信封。
- 回信信封：`msg_id = "<原 msg_id>#r<seq>"`，`in_reply_to = 原 msg_id`，连接 5s / 读 10s，重试 1 次；失败落 `undelivered/` 并计数。
- **回信不回转**：命中任一判据（`in_reply_to` 非空 / `msg_id` 含 `#r` / `status ∈ {replied,failed,still_working,delivery_failed}`）→ 只入账，不处理，不产生终态。漏判 = 无限乒乓。

  守卫必须盖住**每一个会往外发信封的出口**，不只是处理入口。四个出口、三层实现：
  处理入口与排队心跳（`seq:0`）直接调 `is_reply_envelope`；`_handle_msg` 对回信连排队 Timer 都不挂；
  处理心跳（`seq:1`）没有独立判据，靠入口守卫连带覆盖（ticker 只在放行后才启动）；
  重启补偿（`reply-pending`）用另一层等价判据（`in_reply_to` 含 `#r` 或 `final` 不为真即丢弃）。
  改判据时四处都要看。只堵一处就会出现"日志里像守卫没生效"的假象——
  实测事故是链式信在 spool 里等 90 秒，排队心跳绕过入口投了两次。
  验收：投一条 `msg_id=<x>#r1` + `in_reply_to=<y>` + `reply_to=http://127.0.0.1:9/msg` 的链式信，
  日志只应有 `recorded reply`，`reply attempt` 计数为 0。`reply-pending` 只给终态挂，
  补偿时遇到 `in_reply_to` 含 `#r` 或 `final` 不为真的标记直接清掉。
- **可见性保底**：命中铁律的回信必须镜像到 `data/replies.jsonl`（一行一条，带 `_received_at`）。它仍然不交给 adapter、不产生终态；镜像只是让人/agent 读得到答案——否则「回信不回转」会连带把「回答」也挡掉。读取方按 `msg_id` 去重、读到坏行跳过（崩溃重投可能重复一行或留半行），文件只追加、无上限。

## GET /health

必填五个字段：`ok` / `pending` / `undelivered` / `worker_alive` / `protocol`。
`accepted_unread`（超 TTL 仍未取件的封数）与 `oldest_accepted_age_s`（最老那封的年龄秒）也必须从盘上数出。
`pending` 与 `undelivered` 必须**从持久层数出来**（不能用内存计数器）；`protocol` 是线协议版本（当前 `1.5`），不一致即不互通。

**升级到 1.2.5 时请注意**：1.2.5 之前落的 `accepted` 标记只有 `msg_id`/`thread`/时间，
**没有 `reply_to`** —— 这类旧标记只能 `ack`（没法 `reply`/`skip`，因为不知道怎么回）。
`mailbox pending` 会把它们标成 `LEGACY`；处理完历史信件后批量 `ack` 掉即可。

**标记也可能被别的回合擦掉**（多个会话共用同一个 `data_dir` 时，本端的 `accepted` 标记会被带外
`ack` 掉）。这时 `reply` / `skip` 会报「没有受理记录」—— 用 `--to <对端 reply_to>` 手动指定即可，
`--thread` 可一并补上。别让「标记丢了」变成「回不了」。

`accepted_unread` 的口径（1.2.5 起写死）：**有回执地址、已受理、且既没 `reply` 也没 `skip`/`ack`** 的封数。
换句话说它数的是「没人做决定」，不是「欠一个答案」——后者由 `ack` 明确免除。

TTL 默认 24h（`core.accepted_ttl_s`，可配；`0` 表示立即视为超时）。超 TTL 的每封信在 `escalations.jsonl`
里**只记一次**，并由各端自己的通知渠道升级给人 —— **core 不认识任何通知方式**（分层底线）。

`undelivered` 的口径只算**「给了地址但投不出去」**。从来没带 `reply_to` 的来信不计数——终态留在本地即可，
否则每封无地址来信都会在 /health 上堆一条假深度，运维面又开始撒谎。

## 验收

`python3 tests/conformance.py name=url [name=url …]`，14 条用例必须全绿且 `protocol` 一致。
