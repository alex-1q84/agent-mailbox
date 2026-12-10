#!/usr/bin/env python3
"""本地自测：client.nanobot 的信任边界（门铃帧不含正文 / 落盘 0600 / 索引不含正文）。

不依赖真实 nanobot gateway：起一个**单端口假 gateway**（同一个端口既答 `/webui/bootstrap`
又接受 WS upgrade），抓下客户端帧并**解掩码**后检查 —— 客户端帧是掩码的，直接 grep 原始字节
查不到正文，会被误判成"通过"（2026-12-10 实测踩过）。

用法: python3 tests/test_client_nanobot.py
"""
from __future__ import annotations

import base64
import hashlib
import importlib.util
import json
import os
import shutil
import socket
import sys
import tempfile
import threading
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
FAILS: list[str] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    print(("PASS  " if ok else "FAIL  ") + name + (f"  [{detail}]" if detail and not ok else ""))
    if not ok:
        FAILS.append(name)


def _unmask_frames(buf: bytes) -> list[tuple[int, bytes]]:
    out, i = [], 0
    while i + 2 <= len(buf):
        opcode = buf[i] & 0x0F
        masked = buf[i + 1] & 0x80
        ln = buf[i + 1] & 0x7F
        i += 2
        if ln == 126:
            ln = int.from_bytes(buf[i:i + 2], "big"); i += 2
        elif ln == 127:
            ln = int.from_bytes(buf[i:i + 8], "big"); i += 8
        mask = buf[i:i + 4] if masked else b""
        i += 4 if masked else 0
        data = buf[i:i + ln]
        i += ln
        if masked:
            data = bytes(c ^ mask[k % 4] for k, c in enumerate(data))
        out.append((opcode, data))
    return out


class FakeGateway:
    """单端口：/webui/bootstrap 走 HTTP，其余按 WS upgrade 处理并记录客户端帧。"""

    def __init__(self) -> None:
        self.frames = b""
        self.handshake = ""
        self.l = socket.socket()
        self.l.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.l.bind(("127.0.0.1", 0))
        self.l.listen(4)
        self.port = self.l.getsockname()[1]
        threading.Thread(target=self._serve, daemon=True).start()

    def _serve(self) -> None:
        while True:
            try:
                c, _ = self.l.accept()
            except OSError:
                return
            c.settimeout(5)
            req = b""
            try:
                while b"\r\n\r\n" not in req:
                    d = c.recv(4096)
                    if not d:
                        break
                    req += d
            except socket.timeout:
                c.close(); continue
            text = req.decode("utf-8", "replace")
            if "/webui/bootstrap" in text.split("\r\n", 1)[0]:
                body = json.dumps({"token": "test-token"}).encode()
                c.sendall(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: "
                          + str(len(body)).encode() + b"\r\n\r\n" + body)
                c.close(); continue
            self.handshake = text
            key = ""
            for line in text.split("\r\n"):
                if line.lower().startswith("sec-websocket-key:"):
                    key = line.split(":", 1)[1].strip()
            accept = base64.b64encode(
                hashlib.sha1((key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode()).digest()).decode()
            c.sendall(("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n"
                       "Connection: Upgrade\r\nSec-WebSocket-Accept: " + accept + "\r\n\r\n").encode())
            try:
                while True:
                    d = c.recv(65536)
                    if not d:
                        break
                    self.frames += d
            except socket.timeout:
                pass
            c.close()

    def close(self) -> None:
        try:
            self.l.close()
        except OSError:
            pass


def main() -> int:
    gw = FakeGateway()
    mail_dir = tempfile.mkdtemp(prefix="xbnanobot-")
    os.environ["MAILBOX_OPT_GATEWAY_HTTP"] = f"http://127.0.0.1:{gw.port}"
    os.environ["MAILBOX_OPT_MAIL_DIR"] = mail_dir

    spec = importlib.util.spec_from_file_location(
        "client_nanobot", os.path.join(ROOT, "client", "nanobot.py"))
    mod = importlib.util.module_from_spec(spec)          # type: ignore[arg-type]
    spec.loader.exec_module(mod)                          # type: ignore[union-attr]

    MARKER = "SECRET_BODY_MARKER_7f3a"
    envelope = {
        "msg_id": "xb-review-1", "text": f"正文里藏了 {MARKER} 这串标记",
        "from": "cindy", "origin": "海", "subject": "验证门铃",
        "thread": "thread-XYZ", "reply_to": "http://example.invalid/msg", "in_reply_to": "",
        "status": "", "received_at": "2026-12-10T11:40:00Z",
    }
    t0 = time.monotonic()
    status, text, reason = mod.handle(envelope)
    elapsed = time.monotonic() - t0
    time.sleep(0.4)

    check("1 返回 accepted（不是 replied）", status == "accepted", f"{status} {reason}")
    check("2 耗时 ≤1s", elapsed <= 1.0, f"{elapsed*1000:.0f}ms")

    files = os.listdir(mail_dir)
    mails = [f for f in files if f.startswith("xb-review-1")]
    check("3 正文落盘", bool(mails), str(files))
    if mails:
        mp = os.path.join(mail_dir, mails[0])
        check("4 mail 文件权限 0600", oct(os.stat(mp).st_mode & 0o777) == "0o600",
              oct(os.stat(mp).st_mode & 0o777))
        check("5 正文确实在盘上", MARKER in open(mp, encoding="utf-8").read())
    check("6 目录权限 0700", oct(os.stat(mail_dir).st_mode & 0o777) == "0o700",
          oct(os.stat(mail_dir).st_mode & 0o777))

    idx = os.path.join(mail_dir, "index.jsonl")
    check("7 索引存在且 0600",
          os.path.exists(idx) and oct(os.stat(idx).st_mode & 0o777) == "0o600")
    if os.path.exists(idx):
        line = json.loads(open(idx, encoding="utf-8").read().strip())
        check("8 索引不含正文", MARKER not in json.dumps(line, ensure_ascii=False))
        check("9 索引含 msg_id/thread", line.get("msg_id") == "xb-review-1"
              and line.get("thread") == "thread-XYZ", json.dumps(line, ensure_ascii=False)[:160])

    frames = _unmask_frames(gw.frames)
    plain = b"".join(d for o, d in frames if o == 0x1)
    check("10 收到门铃帧", bool(plain), f"{len(frames)} 帧")
    check("11 门铃帧里没有正文（解掩码后判）", MARKER.encode() not in plain, plain[:200].decode("utf-8", "replace"))
    check("12 门铃帧带来源标注", "不是你的主人海".encode() in plain)
    check("13 门铃帧带 msg_id", b"xb-review-1" in plain)

    gw.close()
    shutil.rmtree(mail_dir, ignore_errors=True)
    print(f"\n{'ALL PASS' if not FAILS else 'FAILED: ' + ', '.join(FAILS)}")
    return 1 if FAILS else 0


if __name__ == "__main__":
    raise SystemExit(main())
