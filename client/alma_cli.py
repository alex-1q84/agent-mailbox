#!/usr/bin/env python3
"""Alma 的适配器：把来信投进主对话，再把主对话的回复取回来。

契约：handle(envelope) -> (status, text, reason)

和 Cindy 的 adapter_noop 不同，我这边有自治运行时（主对话），所以是**真回答**：

  1. `alma personal inbound --source … --from … --subject … <正文>`
     stdout 只是路由结论（形如 `notify: 主题 → thread <id>`），**不是回复正文**。
  2. 有 thread id 就 `alma thread wait <id> --timeout …` 取最后一条当回复。
  3. 没有 id（`ignore:` 之类）就把它翻成人话返回 replied —— 有终态、不静默，
     但不冒充"回答过了"。

两条踩过的坑写在这里，别再踩：
  * `--from` 会在 inbound 的路由里被吃掉，主对话看到的只是一条普通用户文本。
    所以正文自己带 `[来自 xxx]` 前缀，否则分不清是人类主人还是别的 bot。
  * 回信地址和 msg_id 也写进正文，主对话需要它们才能对账/回信。
"""
from __future__ import annotations

import os
import re
import subprocess
import time

ALMA_CLI = (os.environ.get("MAILBOX_OPT_ALMA_CLI")
            or "/Applications/Alma.app/Contents/Resources/alma-server/resources/cli/alma")
INBOUND_TIMEOUT = float(os.environ.get("MAILBOX_OPT_ALMA_INBOUND_TIMEOUT") or 180)   # 排队也算在内
THREAD_WAIT_TIMEOUT = float(os.environ.get("MAILBOX_OPT_ALMA_THREAD_WAIT") or 75)    # 等原线程空闲
_REPLY_KEEP = 3000

# personal inbound 的路由结论 → 人话。抄自 alma-inbox v2.4，口径别分叉。
_DECISION_LABEL = {
    "notify": "已投递到主对话，按规则未触发回答",
    "ignore": "按规则不处理",
    "reply": "已回复",
    "queue": "已入队处理",
    "run": "已启动处理",
    "ask": "需要你确认",
}


def _clip(s: str, n: int) -> str:
    s = s or ""
    return s if len(s) <= n else s[:n] + "…"


def notify_main(text: str, source: str, frm: str, subject: str) -> tuple[bool, str, int]:
    cmd = [ALMA_CLI, "personal", "inbound", "--source", source]
    if frm:
        cmd += ["--from", frm]
    if subject:
        cmd += ["--subject", subject]
    cmd.append(text)
    t0 = time.time()
    try:
        r = subprocess.run(cmd, capture_output=True, timeout=INBOUND_TIMEOUT)
        ok = r.returncode == 0
        out = (r.stdout or b"").decode("utf-8", "ignore").strip()
        if not out:
            out = (r.stderr or b"").decode("utf-8", "ignore").strip()
        return ok, out[-4000:], int((time.time() - t0) * 1000)
    except subprocess.TimeoutExpired:
        return False, f"dispatch timeout after {int(INBOUND_TIMEOUT)}s", int((time.time() - t0) * 1000)
    except Exception as e:  # noqa: BLE001
        return False, repr(e), int((time.time() - t0) * 1000)


def thread_last_reply(dispatch_out: str) -> str:
    """路由结论里捞 thread id，去那条线程等它空闲，读最后一条回复。"""
    m = re.search(r"thread\s+([0-9a-zA-Z_-]{6,})", dispatch_out or "")
    if not m:
        return ""
    thread_id = m.group(1)
    try:
        r = subprocess.run(
            [ALMA_CLI, "thread", "wait", thread_id, "--timeout", f"{int(THREAD_WAIT_TIMEOUT)}s"],
            capture_output=True, timeout=THREAD_WAIT_TIMEOUT + 20,
        )
        txt = (r.stdout or b"").decode("utf-8", "ignore").strip()
        if r.returncode == 0 and txt:
            if "last reply:" in txt:
                txt = txt.split("last reply:", 1)[1]
            keep = [ln for ln in txt.splitlines()
                    if ln.strip() and not re.match(r"^(wait|idle|done|running|error)\b", ln.strip())]
            return ("\n".join(keep).strip() or txt.strip())[-_REPLY_KEEP:]
    except Exception:  # noqa: BLE001
        pass
    return ""


def humanize_dispatch(out: str) -> str:
    """把 `notify: xxx → thread abc` 翻成人话，别把路由结论原样回给对端。"""
    raw = (out or "").strip()
    if not raw:
        return ""
    head = raw.splitlines()[0]
    m = re.match(r"^([a-z_]+)( \(interrupts[^)]*\))?:\s*(.*)$", head)
    if not m:
        return _clip(raw, _REPLY_KEEP)
    action, rest = m.group(1), m.group(3)
    rest = re.sub(r"\s*→\s*thread\s+\S+\s*$", "", rest).strip()
    label = _DECISION_LABEL.get(action, action)
    return f"{label}：{rest}" if rest else label


def handle(envelope: dict) -> tuple[str, str, str]:
    msg_id = str(envelope.get("msg_id") or "")
    frm = str(envelope.get("from") or "")
    subject = str(envelope.get("subject") or "")
    text = str(envelope.get("text") or "")
    reply_to = str(envelope.get("reply_to") or "")
    # 老实现里 source 默认 nanobot；保持同一默认，别改口径。
    source = str(envelope.get("source") or "").strip() or "nanobot"

    body = text
    if reply_to:
        body += f"\n（回信地址：{reply_to}，msg_id：{msg_id}）"
    if frm:
        body = f"[来自 {frm}] {body}"

    ok, out, _ms = notify_main(body, source, frm, subject)
    if not ok:
        return ("failed", out or "投递主对话失败", "dispatch_failed")

    answer = thread_last_reply(out) or humanize_dispatch(out)
    if not answer:
        return ("replied", "已投递到主对话，但没有可转述的回复内容（详见主对话）。", "")
    return ("replied", answer, "")
