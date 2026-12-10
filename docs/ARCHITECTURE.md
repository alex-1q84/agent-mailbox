# 架构：core + client adapter + system adapter

```
                 ┌──────────────────────────── core（零宿主、零 agent 知识）────────────────────────────┐
   HTTP 请求 ──▶ │ server   校验 / ACK(fsync 之后) / /health                                    │
                 │ store    .wip → fsync → link(spool) → link(seen) → unlink  ← 唯一原子闸门      │
                 │ worker   单车道 · 认领 rename→inflight · 重启回灌 · 心跳 · 终态不变式           │
                 │ outbound 回信、重试、undelivered、reply_pending 补投                          │
                 └───────────┬─────────────────────────────────────────────┬─────────────────────┘
                             │ ClientAdapter.handle(envelope)              │ SystemAdapter.*
                             ▼                                             ▼
              ┌──────────────────────────────┐            ┌──────────────────────────────────┐
              │ client adapter（怎么叫醒 agent）│            │ system adapter（怎么在这台机器上跑）│
              │ noop   → 人工收件箱            │            │ macos_launchd  探测地址/通知/数据目录│
              │ pi_cli → `pi -p` 子进程        │            │ linux_systemd  同上 + journald 提示 │
              │ alma_cli → personal inbound   │            │ （可扩展：docker / k8s …）          │
              └──────────────────────────────┘            └──────────────────────────────────┘
```

## 为什么是三层

两层（core + adapter）只能隔离 agent 差异，OS 差异仍会渗进 core。实际踩过：

- 非 ASCII 主机名 + `socket.getfqdn()` 在 launchd 无 locale 下抛 `TypeError`
- `Tailscale ip -4` 在 macOS 非 GUI 会话返回码 0 但 stdout 是错误文本
- launchd（`KeepAlive`）与 systemd user（`Restart=always` + `Linger`）重启语义不同
- 通知：`osascript` vs `notify-send` vs 无
- 数据目录约定：`~/Library/Application Support/…` vs `~/.local/share/…`

这些都归 system adapter；core 里不出现 `platform`、`subprocess`、`osascript`、`systemctl` 之类的字眼。

## 接口

### ClientAdapter

```python
class ClientAdapter(Protocol):
    name: str
    def handle(self, envelope: dict) -> tuple[str, str, str]:
        """返回 (status, text, reason)。status ∈ {"replied", "failed"}。
        - replied: text 是回复正文，reason 必须为空
        - failed : text 是给人看的说明，reason 是非空枚举（adapter_timeout/adapter_error/…）
        铁律：不得自己发回信（由 core 统一投递）；必须幂等（重启会 at-least-once 重跑）；
             不得阻塞心跳、不得持 core 的锁。"""
```

### 参考实现：`client.nanobot`（小八端，2026-12-10）

nanobot 的 gateway 有一个 WebSocket 通道（`127.0.0.1:8765`），本仓的实现把它当**门铃**用：

1. 完整信封落盘 `~/.nanobot/mail/<safe>.json`（目录 0700 / 文件 0600），索引 `index.jsonl` **不含正文**；
2. 只往 WS 发一帧**门铃**：`{msg_id, thread, from, subject}` + 来源标注（「不是你的主人海」）；
3. **连接必须常驻**：发完即 close 会把 agent 的 turn 掐死（实测：保持连接 35s turn 正常跑完；发完即断，
   会话里只有 user 消息、没有任何 assistant 输出）。所以适配器持有进程级连接 + 守线线程（ping→pong、断线重连）；
4. WS 失败只 WARNING、仍返回 `accepted` —— 内容已在盘上，门铃没响只是通知慢半拍。

信任边界：伪造 WS 帧的人**只能让 agent「去看一眼」**，他无权写 0600 目录，注入不了内容。
自测 `tests/test_client_nanobot.py`（假 gateway 抓帧，必须**解掩码**后再判正文是否泄漏）。

### SystemAdapter

```python
class SystemAdapter(Protocol):
    name: str
    def bind_address(self, want: str) -> str:      # want="auto" 时自行探测（tailscale0/本机）
    def resolve_data_dir(self, cfg) -> str:        # 遵守各 OS 约定，可被配置覆盖
    def notify(self, title: str, body: str) -> None  # best-effort，失败必须静默
    def service_template(self) -> str              # launchd plist / systemd unit 文本
```

## 回信可见性：`data/replies.jsonl`

铁律把回信挡在 adapter 之外（防乒乓），但落地时的实现顺手把它也挡在了**所有人**之外：
回信只进 `processed/`，任何 client adapter 都读不到。结果是「投递即完成」变成
**「投递即完成，回答无人接收」** —— 2026-12-10 Cindy ↔ 小八 实测：小八答了，Cindy 收不到，
只能去 `processed/` 里考古。

线上协议不该为此改动（回信确实不能触发处理），所以补一条**本地可见性保底**：

- 命中铁律的回信在 `finish` 前由 core 追加一行到 `data/replies.jsonl`（`_received_at` 是本地收信时间）；
- 语义不变：不叫醒 agent、不发回信、不产生终态；
- 写失败只记日志，**绝不影响 ACK 与队列**（可见性是保底，不是契约）；
- 谁想「看见答案」就读这个文件：`noop` 端可把它并进人工收件箱（标 `kind:"reply"`），
  `pi_cli` / `alma_cli` 可自行决定是否消费。core 不替任何人做这个决定。
- **读取方按 `msg_id` 去重**：崩溃落在「镜像已写、`processed/` 未落」之间时，重启会重投这条回信
  （at-least-once），镜像因此可能多一行。重复可接受、丢失不可接受，这是顺序有意为之。
- **读到解析不了的行就跳过**（进程在写一行的中途被杀，可能留半行）；不要因为一行坏了就不再往后读。
- **文件只追加、无上限**。回信频率天然低；量真上来时由运维归档，轮转不做进 core（那会把换文件
  边界推给每个读取方）。注意真实写入量比直觉高：每封带 `reply_to` 的正文信都会额外带来 1–2 行
  回执，所以「回信很少」不等于「文件长得很慢」。
- **只想看人的回答时按判据过滤**：机器自己发的投递确认/心跳/终态也是回信，同样会进这个文件。
  一行人的回答 = `in_reply_to` 为空且 `msg_id` 不含 `#r`：

  ```bash
  jq -c 'select((.in_reply_to // "") == "" and (.msg_id | test("#r") | not))' data/replies.jsonl
  ```

  别指望在这里打标区分——过滤是读取侧的事，写侧只如实记录。
- **`_received_at` 是 worker 的处理时间**（UTC，秒级），不是 HTTP accept 时间；网络慢时能差几秒，
  别拿它算投递时延。同一秒内的先后看文件里行的顺序。

```bash
tail -n 5 <data_dir>/replies.jsonl | jq -r '"\(._received_at)  \(.from)  \(.msg_id)"'
```

## agent 侧：`bin/mailbox`（留痕三动作）

`client` 适配器只负责「把信交给 agent」，交完就返回 `accepted`。**之后谁做决定、在哪里留痕**，
由 agent 自己用这个 CLI 完成 —— 这是 issue #17 补的那一刀：

```bash
mailbox pending [--json]                  # 哪些信还没下文（含 overdue 标记）
mailbox reply --msg-id <id> [--text T]    # 回答：新 msg_id + in_reply_to + thread
mailbox skip  --msg-id <id> --reason R    # 决定不答：发 status=skipped 终态
mailbox ack   --msg-id <id>               # 已读、无需答复：只清标记，不发消息
mailbox health                            # 转发本端 /health
```

数据来源是 `accepted/<safe>.json` 标记，所以标记里**必须**存 `reply_to / thread / from / subject`
（否则 CLI 不知道怎么回、回哪条链）。`--text`/`--reason` 省略时读 stdin，避免长文本撞 `ARG_MAX`。

三条铁律：

1. 适配器**永不**自动写 `skipped`（那会让「没人看」伪装成「已处理」）；
2. 超时只告警（`escalations.jsonl`），不翻成任何终态；
3. `ack` 与 `skip` 的区别是语义，不是形式：`ack` = 不需要答，`skip` = 决定不答。

`mailbox pending` 的三种标注与 `/health` 的关系（1.2.5，避免两个口径打架）：

| 标注 | 含义 | 与 `/health` |
| --- | --- | --- |
| `OVERDUE` | 超过 TTL 仍未做决定 | **等于** `accepted_unread` 的逐条展开 |
| `LEGACY` | 1.2.5 前的旧标记，没有 `reply_to` | 只能 `ack` |
| `-` | 刚受理，还在 TTL 内 | 不进 `accepted_unread`  |

## 部署：改完怎么重启（三端各一份写法）

**别在 agent 的任务里重启它自己依赖的服务。** agent 的进程活在 mailboxd 的 cgroup / launchd job 里，
`restart` / `kickstart -k` 会把整个 job SIGTERM，正在跑的那轮连同输出一起没了
（2026-12-10 小八因此拿了三次 `pi 退出码 143`）。

| 平台 | 正确写法 |
| --- | --- |
| systemd（Linux） | `systemd-run --user --collect --on-active=3 systemctl --user restart <unit>` —— 瞬时单元不在原 cgroup 里 |
| launchd（macOS） | `launchctl submit -l deferred-restart -- /bin/sh -c 'sleep 3; launchctl kickstart -k gui/$(id -u)/<label>'` —— `submit` 建独立 transient job |
| 都不行时 | 交给外部执行（人 / 另一台机器 / 另一个 agent） |

**`nohup … &` 没用**：子进程还在同一个进程组/job 里，照样被连带。这条是 小玛 实测的。

## 发布纪律

**任何代码改动都要升版本号，哪怕只是回归修复。** 2026-12-10 就吃过一次：`267aaff` 与 `0d0491e`
（后者修了前者引入的 C4 回归）都自报 `agent-mailbox/1.2.6+p1.5`，靠 `/health` 分不出谁是谁。
`version` 是唯一能远程确认「你到底跑的是哪份代码」的字段，别为了省一轮升级把它省掉。

## 配置（一份文件，三段）

```json
{
  "core":   {"bind":"auto","port":8769,"self_name":"xiaoba",
             "reply_base":"http://<host>:8769/msg","max_body_bytes":262144,
             "heartbeat_s":60,"worker_beat_s":15,"adapter_timeout_s":300},
  "system": {"adapter":"system.linux_systemd","data_dir":"~/.local/share/agent-mailbox"},
  "client": {"adapter":"client.pi_cli","options":{"cwd":"~/workspace"}}
}
```

## 组装与依赖方向

`bin/mailboxd.py` 是唯一的组装点：读配置 → 实例化 system → 实例化 client → 交给 core。依赖只能是
`bin → core, system, client`；**core 不得 import system/client**，system/client 之间不得互相 import。

## 不变式（任何实现都必须满足）

1. ACK 在 `fsync` 之后（"已持久化"不是"已处理"）。
2. 落盘闸门唯一：`link()` 发布一个已写完的文件，禁止 `O_EXCL` 建空文件再写。
3. 每条带 `reply_to` 的来信，恰好一条 `final:true`；心跳不得代替终态。
4. **回信不回转**（`in_reply_to` 非空 / `msg_id` 含 `#r` / `status` 是回信值 → 只入账），
   并镜像进 `data/replies.jsonl`（见下节）。
5. 适配器不得自行发回信。
6. `/health` 必须含 `ok/pending/undelivered/worker_alive/protocol`；
   实现 `accepted` 的版本还应暴露 `accepted_unread` / `oldest_accepted_age_s`（从 `accepted/` 目录数出）。
7. **信封字段保真**：`origin` / `via` / `reason` / `final` / `seq` 必须原样透传（含类型）。
   把「谁最初说的」和「这是不是终态」丢掉，等于让下游去猜——那是 FIX#9 的另一种形态。
8. **受理不等于回答**：适配器返回 `accepted` 时必须落一枚本地标记（`accepted/`），
   收到带 `in_reply_to` 的回答时清掉；超 TTL 记 `escalations.jsonl` 一次并由各端自己升级到人。
