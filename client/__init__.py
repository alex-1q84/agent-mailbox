"""Client adapters: 只负责"怎么叫醒这台机器上的 agent"。core 不得 import 本包。

契约：handle(envelope: dict) -> (status, text, reason)
  status ∈ {"replied", "failed"}
  replied → text 是回复正文, reason 必须 ""
  failed  → text 是说明, reason 是非空枚举(adapter_timeout / adapter_error / …)

铁律：
  1. 不得自己发回信 —— 把结论 return 给 core, 由 core 统一投递。
  2. 必须幂等 —— 重启时 inflight 回灌 spool, 会被 at-least-once 重跑。
  3. 不得阻塞心跳、不得持 core 的锁。
"""

# ---------------------------------------------------------------------------
# 配置注入约定
#   bin/mailboxd.py 把 client.options 里的每个键注入为环境变量：
#     options.pi_workdir  ->  MAILBOX_OPT_PI_WORKDIR   （键名转大写）
#   适配器必须按这个约定读，不要自创变量名。
#   规矩：适配器只读 MAILBOX_OPT_*，不得自创变量名，也不保留旧名兜底
#   （2026-12-02 曾因 bin 写 MAILBOX_OPT_*、适配器读 MAILBOX_PI_* 导致 options 静默失效）。
# ---------------------------------------------------------------------------
