#!/usr/bin/env python3
"""本地单机自测：FIX#10 —— reply_to 指向自己不能把自己变成放大器。

只起一个真实实例（127.0.0.1 + 随机端口 + 临时数据目录）+ 一个「诱饵」HTTP 端口当对端，
不跨机、不需要别的 agent。验三件事：

  1. 来信不带 reply_to   → 照常处理，但不往任何地方投终态，也不涨 undelivered
  2. 来信 reply_to = 自己 → 按「没有回信地址」处理（只 WARNING），队列不涨（关键：不放大）
  3. 来信 reply_to = 对端 → 终态照旧投给对端，一次不多一次不少

用法: python3 tests/test_self_reply.py
"""
from __future__ import annotations

import json
import os
import shutil
import socket
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

FAILS: list[str] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    print(("PASS  " if ok else "FAIL  ") + name + (f"  [{detail}]" if detail and not ok else ""))
    if not ok:
        FAILS.append(name)


def post(url: str, body: dict, timeout: float = 10.0) -> tuple[int, dict]:
    data = json.dumps(body, ensure_ascii=False).encode()
    req = urllib.request.Request(url, data=data,
                                 headers={"Content-Type": "application/json"}, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, json.loads(r.read().decode("utf-8", "ignore") or "{}")
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read().decode("utf-8", "ignore") or "{}")


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_for(pred, timeout: float = 8.0, step: float = 0.05):
    end = time.time() + timeout
    while time.time() < end:
        v = pred()
        if v:
            return v
        time.sleep(step)
    return None


def read_jsonl(path: str) -> list[dict]:
    if not os.path.exists(path):
        return []
    out = []
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                out.append(json.loads(line))
    return out


class Decoy:
    """假对端：只收 POST，把信封记下来。"""

    def __init__(self) -> None:
        self.got: list[dict] = []
        decoy = self

        class H(BaseHTTPRequestHandler):
            def log_message(self, *a):        # 静音
                pass

            def do_POST(self):
                n = int(self.headers.get("Content-Length") or 0)
                body = self.rfile.read(n)
                try:
                    decoy.got.append(json.loads(body.decode("utf-8", "ignore") or "{}"))
                except Exception:
                    decoy.got.append({"_raw": body[:200].decode("utf-8", "ignore")})
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", "2")
                self.end_headers()
                self.wfile.write(b"{}")

        self.port = free_port()
        self.srv = ThreadingHTTPServer(("127.0.0.1", self.port), H)
        threading.Thread(target=self.srv.serve_forever, kwargs={"poll_interval": 0.2},
                         daemon=True).start()

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.port}/msg"


def main() -> int:
    import core.mailboxd as core

    tmp = tempfile.mkdtemp(prefix="mailbox-selfrepl-")
    inbox = os.path.join(tmp, "human-inbox.jsonl")
    os.environ["MAILBOX_OPT_HUMAN_INBOX"] = inbox
    port = free_port()
    self_url = f"http://127.0.0.1:{port}/msg"

    cfg = {
        "bind": "127.0.0.1", "port": port, "self_name": "self-test",
        "reply_base": self_url,
        "max_body_bytes": 262144, "heartbeat_s": 60, "worker_beat_s": 1,
        "adapter_timeout_s": 30, "data_dir": tmp, "adapter": "client.noop:handle",
    }
    srv = core.build_and_start(cfg)
    decoy = Decoy()
    url = self_url
    threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.2},
                     name="http", daemon=True).start()
    print(f"self={url}  decoy={decoy.url}  data={tmp}")

    def processed() -> int:
        return len([n for n in os.listdir(os.path.join(tmp, "processed")) if n.endswith(".json")])

    try:
        # ---------- 1) 不带 reply_to ----------
        code, body = post(url, {"msg_id": "sr-1", "text": "没有回信地址的来信"})
        check("1 不带 reply_to：200 stored", code == 200 and body.get("ack") == "stored")
        wait_for(lambda: [r for r in read_jsonl(inbox) if r["msg_id"] == "sr-1"])
        time.sleep(0.8)
        check("1 不带 reply_to：进了人工收件箱",
              [r["msg_id"] for r in read_jsonl(inbox)] == ["sr-1"], str(read_jsonl(inbox)))
        check("1 不带 reply_to：没有投给任何地方", len(decoy.got) == 0, str(decoy.got)[:200])
        check("1 不带 reply_to：undelivered 不涨（不是投不出去）",
              json.loads(urllib.request.urlopen(url.replace("/msg", "/health"), timeout=5)
                         .read().decode())["undelivered"] == 0)

        # ---------- 2) reply_to 指向自己（FIX#10 的核心）----------
        before = processed()
        code, body = post(url, {"msg_id": "sr-2", "text": "回我自己", "reply_to": self_url})
        check("2 reply_to=自己：200 stored", code == 200 and body.get("ack") == "stored")
        wait_for(lambda: [r for r in read_jsonl(inbox) if r["msg_id"] == "sr-2"])
        time.sleep(1.2)
        check("2 reply_to=自己：来信本身照常处理（进人工收件箱）",
              any(r["msg_id"] == "sr-2" for r in read_jsonl(inbox)))
        check("2 reply_to=自己：没有投给诱饵", len(decoy.got) == 0, str(decoy.got)[:200])
        check("2 reply_to=自己：队列只多了这 1 封（不放大）", processed() - before == 1,
              f"processed +{processed() - before}")

        # ---------- 3) reply_to 指向对端（正常路径不能被改坏）----------
        before, decoy_n = processed(), len(decoy.got)
        code, body = post(url, {"msg_id": "sr-3", "text": "正常的来回", "reply_to": decoy.url})
        check("3 reply_to=对端：200 stored", code == 200 and body.get("ack") == "stored")
        wait_for(lambda: len(decoy.got) > decoy_n)
        time.sleep(0.6)
        got = decoy.got[decoy_n:]
        check("3 reply_to=对端：对端恰好收到 1 条终态", len(got) == 1, f"{len(got)} 条")
        env = got[0] if got else {}
        check("3 终态信封形态正确",
              str(env.get("msg_id", "")).endswith("#r2")
              and env.get("in_reply_to") == "sr-3"
              and env.get("status") in ("replied", "failed", "accepted", "skipped"),
              json.dumps(env, ensure_ascii=False)[:200])
        check("3 正常路径不产生自投", processed() - before == 1, f"processed +{processed() - before}")

        health = json.loads(urllib.request.urlopen(url.replace("/msg", "/health"), timeout=5).read().decode())
        check("4 /health 干净", health["ok"] and health["pending"] == 0 and health["undelivered"] == 0,
              json.dumps(health, ensure_ascii=False))

        # ---------- 5) 判据抽取 + status 单独命中要留 WARNING（issue #6）----------
        check("5 reply_guard_reason 三条判据各自认对",
              core.reply_guard_reason({"msg_id": "a", "in_reply_to": "z"}) == "in_reply_to"
              and core.reply_guard_reason({"msg_id": "a#r1"}) == "#r"
              and core.reply_guard_reason({"msg_id": "a", "status": "still_working"}) == "status"
              and core.reply_guard_reason({"msg_id": "a", "text": "x"}) == "")
        # in_reply_to 与 status 同时存在时不该报「仅 status」
        check("5 同时命中两条时不误报 status",
              core.reply_guard_reason({"msg_id": "a#r1", "status": "replied"}) == "#r")
    finally:
        srv.shutdown()
        srv.worker.stop()
        decoy.srv.shutdown()
        shutil.rmtree(tmp, ignore_errors=True)

    print(f"\n{'ALL PASS' if not FAILS else 'FAILED: ' + ', '.join(FAILS)}")
    return 1 if FAILS else 0


if __name__ == "__main__":
    raise SystemExit(main())
