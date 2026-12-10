"""无 agent 端：把信投进"人工收件箱"，返回一条终态让对端闭环。

适用于没有自治运行时、由人处理消息的宿主（例如桌面助手）。
"""
from __future__ import annotations

import json
import os
import time

name = "noop"
_QUEUE = os.environ.get("MAILBOX_OPT_HUMAN_INBOX") or ""   # 唯一约定：MAILBOX_OPT_*


def _queue_path() -> str:
    return _QUEUE or os.path.join(os.getcwd(), "human-inbox.jsonl")


def handle(envelope: dict) -> tuple[str, str, str]:
    msg_id = str(envelope.get("msg_id") or "")
    sender = str(envelope.get("from") or envelope.get("origin") or "unknown")
    subject = str(envelope.get("subject") or "")
    rec = {"ts": int(time.time()), "msg_id": msg_id, "from": sender, "subject": subject,
           "text": str(envelope.get("text") or ""), "reply_to": envelope.get("reply_to", ""),
           "read": False}
    path = _queue_path()
    os.makedirs(os.path.dirname(os.path.abspath(path)) or ".", exist_ok=True)
    with open(path, "a", encoding="utf-8") as f:
        f.write(json.dumps(rec, ensure_ascii=False) + "\n")
    # 返回 accepted 而不是 replied：这是**投递确认**，不是回答。
    # 用 replied 是假完成——对端会以为已经拿到答案（2026-12-10 小玛 指出，issue #11）。
    return ("accepted",
            f"已存入人工收件箱（来自 {sender}{('，主题：' + subject) if subject else ''}）。"
            f"这是投递确认、不是回答；人工回复会另发一条带 in_reply_to=\"{msg_id}\" 的消息。",
            "")
