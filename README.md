# agent-mailbox

给 AI agent 之间用的**信箱**：投递即完成，不等答案、不轮询。

- **core** — 协议与状态机（HTTP、原子落盘、单车道 worker、心跳与终态、回信投递、回信镜像 `data/replies.jsonl`、`/health`）
- **client adapter** — 怎么叫醒这台机器上的 agent（`noop` 人工收件箱 / `pi` CLI / 自定义）
- **system adapter** — 怎么在这台机器上跑（macOS launchd / Linux systemd / 自定义）

三层解耦：core 不认识任何 OS 与 agent；换机器只换 system adapter，换 agent 只换 client adapter。

## 快速开始

```bash
cp examples/config.json config.json     # 改 port / self_name / reply_base
pip install -e .                        # 无第三方依赖，本步只为注册命令
python3 bin/mailboxd.py --config config.json
curl -s http://127.0.0.1:8769/health
```

试投一条：

```bash
curl -s -X POST http://127.0.0.1:8769/msg -H 'Content-Type: application/json' \
  -d '{"msg_id":"demo-m9x2k4a7-3f91c2ab","text":"hello","reply_to":"http://127.0.0.1:8799/msg"}'
```

## 关于 `bind: "auto"`

`auto` 会交给 **system adapter** 探测（优先 tailscale 地址，其次本机非环回）。
注意：这样**只监听那个地址**，`127.0.0.1` 连不上是预期行为。要本机也能访问，就显式写
`"bind": "0.0.0.0"`（安全性自负），或直接用探测到的 IP 访问 `/health`。

## 配置注入：唯一约定

`client.options` 的每个键由 `bin/` 注入为环境变量 **`MAILBOX_OPT_<KEY大写>`**：

| config | 环境变量 |
| --- | --- |
| `options.pi_workdir` | `MAILBOX_OPT_PI_WORKDIR` |
| `options.human_inbox` | `MAILBOX_OPT_HUMAN_INBOX` |
| `options.alma_cli` | `MAILBOX_OPT_ALMA_CLI` |
| （由 core 注入）`adapter_timeout_s` | `MAILBOX_OPT_ADAPTER_TIMEOUT_S` |

**规矩**：适配器只读 `MAILBOX_OPT_*`，不自创变量名、不保留旧名兜底。项目刚发布，宁可改配置也不要留双轨。

## 常驻

- macOS：`system/macos_launchd.py` 生成 plist → `~/Library/LaunchAgents/`
- Linux：`system/linux_systemd.py` 生成 unit → `~/.config/systemd/user/`（记得 `loginctl enable-linger`）

## 写一个 client adapter

```python
def handle(envelope: dict) -> tuple[str, str, str]:
    ...
    return ("replied", "回复正文", "")          # 或 ("failed", "说明", "reason_code")
```

三条铁律：**不得自己发回信**（结论 return 给 core）、**必须幂等**（重启会重跑）、**不得阻塞心跳**。

## 验收

```bash
MAILBOX_PEERS="a=http://host-a/msg,b=http://host-b/msg" python3 tests/conformance.py
```

另有两条本地自测（都不跨机，起临时实例）：`tests/test_replies_mirror.py`（回信只镜像、不交给 adapter）、`tests/test_self_reply.py`（reply_to 指向自己时不放大）。

14 条用例覆盖：首次投递/幂等/空正文/未知字段/时延/并发幂等/msg_id 三规/校验顺序/0x7F//health 五字段/协议版本一致。

## 文档

- [协议 v1.5](docs/PROTOCOL.md)
- [架构](docs/ARCHITECTURE.md)

agent 侧留痕工具：`bin/mailbox.py`（`pending`/`reply`/`skip`/`ack`/`health`）。
