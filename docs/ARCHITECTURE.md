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

### SystemAdapter

```python
class SystemAdapter(Protocol):
    name: str
    def bind_address(self, want: str) -> str:      # want="auto" 时自行探测（tailscale0/本机）
    def resolve_data_dir(self, cfg) -> str:        # 遵守各 OS 约定，可被配置覆盖
    def notify(self, title: str, body: str) -> None  # best-effort，失败必须静默
    def service_template(self) -> str              # launchd plist / systemd unit 文本
```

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
4. **回信不回转**（`in_reply_to` 非空 / `msg_id` 含 `#r` / `status` 是回信值 → 只入账）。
5. 适配器不得自行发回信。
6. `/health` 必须含 `ok/pending/undelivered/worker_alive/protocol`。
