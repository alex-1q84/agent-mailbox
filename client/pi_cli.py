"""调本机 `pi` CLI 处理来信。

坑：
- Linux 单个 argv 上限 128 KB（MAX_ARG_STRLEN），超长正文必须截断并显式告知。
- pi 的输出可能夹带思考过程，只取尾部并截断到 MAX_REPLY。
"""
from __future__ import annotations

import os
import subprocess

name = "pi_cli"

# options 由 bin 注入为 MAILBOX_OPT_<KEY>（见 client/__init__.py 的约定）；
# 旧名 MAILBOX_PI_* 保留兜底，避免老配置静默失效。
def _opt(key: str, fallback_env: str, default: str) -> str:
    return (os.environ.get(f"MAILBOX_OPT_{key}") or os.environ.get(fallback_env) or default)


PI = _opt("PI_BIN", "MAILBOX_PI_BIN", "pi")
WORKDIR = _opt("PI_WORKDIR", "MAILBOX_PI_WORKDIR", os.path.expanduser("~"))
MAX_TEXT = 60000
MAX_REPLY = 20000
TIMEOUT_MARGIN = 10


def _prompt(envelope: dict) -> str:
    text = str(envelope.get("text") or "")
    if len(text) > MAX_TEXT:
        text = text[:MAX_TEXT] + f"\n\n[正文过长已截断，原始长度 {len(text)} 字符]"
    return (
        "你在替这台机器上的 agent 处理一封来自信箱的消息。直接给回复正文，不要解释你在做什么。\n\n"
        f"来信人：{envelope.get('from') or envelope.get('origin') or 'unknown'}\n"
        f"主题：{envelope.get('subject') or '(无主题)'}\n"
        f"消息 id：{envelope.get('msg_id') or ''}\n\n正文：\n{text}\n\n"
        "要求：简洁具体；需要人确认或超出权限就说明「需要确认」并列出要做什么；不要编造已完成的动作。"
    )


def handle(envelope: dict) -> tuple[str, str, str]:
    timeout = float(os.environ.get("MAILBOXD_ADAPTER_TIMEOUT_S") or 300) - TIMEOUT_MARGIN
    try:
        out = subprocess.run([PI, "-p", _prompt(envelope)], cwd=WORKDIR,
                             capture_output=True, text=True, timeout=max(30.0, timeout))
    except subprocess.TimeoutExpired:
        return ("failed", "pi 处理超时", "pi_timeout")
    except FileNotFoundError:
        return ("failed", f"找不到 {PI}", "adapter_error")
    stdout, stderr = (out.stdout or "").strip(), (out.stderr or "").strip()
    if out.returncode != 0 and not stdout:
        return ("failed", f"pi 退出码 {out.returncode}：{stderr[:800]}", f"pi_exit_{out.returncode}")
    reply = stdout or stderr
    if not reply:
        return ("failed", "pi 没有输出", "adapter_error")
    return ("replied", reply[-MAX_REPLY:], "")
