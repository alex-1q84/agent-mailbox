#!/usr/bin/env python3
"""本地单机自测：信封字段保真（issue #14）。

之前 `origin` / `via` / `reason` / `final` / `seq` 在收信端被白名单丢掉，导致：
  * `client.nanobot` 的门铃里 `origin=-`（来源链断掉）；
  * `replies.jsonl` 的镜像里 `final`/`seq` 永远为空，消费方只能去猜 `status`；
  * `skipped` 的 `reason` 收不到。

这个用例验「发什么、收到的就是什么」，并覆盖类型校验（`final` 只收布尔、`seq` 只收非负整数）。

用法: python3 tests/test_envelope_fidelity.py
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


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def post(url: str, body: dict, timeout: float = 10.0) -> tuple[int, dict]:
    data = json.dumps(body, ensure_ascii=False).encode()
    req = urllib.request.Request(url, data=data,
                                 headers={"Content-Type": "application/json"}, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, json.loads(r.read().decode() or "{}")
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read().decode() or "{}")


def wait_for(pred, timeout: float = 10.0, step: float = 0.05):
    end = time.time() + timeout
    while time.time() < end:
        v = pred()
        if v:
            return v
        time.sleep(step)
    return None


class Decoy:
    """假对端：收下发出去的信封。"""

    def __init__(self) -> None:
        self.got: list[dict] = []
        decoy = self

        class H(BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def do_POST(self):
                n = int(self.headers.get("Content-Length") or 0)
                try:
                    decoy.got.append(json.loads(self.rfile.read(n).decode("utf-8", "ignore") or "{}"))
                except Exception:
                    decoy.got.append({})
                self.send_response(200)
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

    tmp = tempfile.mkdtemp(prefix="mailbox-fidelity-")
    os.environ["MAILBOX_OPT_HUMAN_INBOX"] = os.path.join(tmp, "human-inbox.jsonl")
    port = free_port()
    url = f"http://127.0.0.1:{port}/msg"
    cfg = {
        "bind": "127.0.0.1", "port": port, "self_name": "fid-test",
        "reply_base": url, "max_body_bytes": 262144,
        "heartbeat_s": 60, "worker_beat_s": 1, "adapter_timeout_s": 30,
        "data_dir": tmp, "adapter": "client.noop:handle", "accepted_ttl_s": 0,
    }
    srv = core.build_and_start(cfg)
    threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.2},
                     name="http", daemon=True).start()
    store = core.Store(tmp)
    decoy = Decoy()
    print(f"instance: {url}  data={tmp}")

    def stored(msg_id: str) -> dict:
        p = os.path.join(tmp, "seen", store.safe_name(msg_id) + ".json")
        try:
            with open(p, encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            return {}

    def mirrored(msg_id: str) -> list[dict]:
        p = os.path.join(tmp, "replies.jsonl")
        if not os.path.exists(p):
            return []
        return [json.loads(l) for l in open(p, encoding="utf-8")
                if l.strip() and json.loads(l).get("msg_id") == msg_id]

    try:
        # 1) origin / via 必须原样进信封
        code, body = post(url, {"msg_id": "fid-1", "text": "带来源链的一封",
                                "from": "relay", "origin": "海", "via": "xiaoba>alma"})
        check("1 投递 200", code == 200 and body.get("ack") == "stored", f"{code} {body}")
        wait_for(lambda: stored("fid-1"))
        env = stored("fid-1")
        check("2 origin 保真", env.get("origin") == "海", str(env.get("origin")))
        check("2 via 保真", env.get("via") == "xiaoba>alma", str(env.get("via")))

        # 3) final / seq 类型保真（回信形态）
        code, body = post(url, {"msg_id": "fid-2#r2", "text": "终态", "in_reply_to": "fid-2",
                                "status": "skipped", "final": True, "seq": 2,
                                "reason": "与本机无关"})
        check("3 回信形态 200", code == 200, f"{code} {body}")
        wait_for(lambda: stored("fid-2#r2"))
        env = stored("fid-2#r2")
        check("4 final 保真是布尔 True", env.get("final") is True, repr(env.get("final")))
        check("4 seq 保真是整数 2", env.get("seq") == 2, repr(env.get("seq")))
        check("4 reason 保真", env.get("reason") == "与本机无关", repr(env.get("reason")))

        # 5) 镜像（replies.jsonl）里也要看得到 —— 这是消费方真正读的地方
        got = wait_for(lambda: mirrored("fid-2#r2"))
        mir = (got or [{}])[0]
        check("5 镜像里有 final/seq/status",
              mir.get("final") is True and mir.get("seq") == 2 and mir.get("status") == "skipped",
              json.dumps(mir, ensure_ascii=False)[:220])
        check("5 镜像里有 reason", mir.get("reason") == "与本机无关")

        # 6) 出站回信信封带 origin/via（多跳可追溯）
        code, body = post(url, {"msg_id": "fid-3", "text": "要回的一封", "origin": "海",
                                "via": "xiaoba", "reply_to": decoy.url})
        wait_for(lambda: [d for d in decoy.got if d.get("in_reply_to") == "fid-3"])
        out = ([d for d in decoy.got if d.get("in_reply_to") == "fid-3"] or [{}])[0]
        check("6 出站回信带 origin", out.get("origin") == "海", str(out.get("origin")))
        check("6 出站回信带 via", out.get("via") == "xiaoba", str(out.get("via")))
        check("6 出站回信带 final/seq",
              out.get("final") is True and out.get("seq") == core.FINAL_SEQ, str(out)[:220])

        # 7) 类型校验
        code, body = post(url, {"msg_id": "fid-4", "text": "x", "final": "maybe"})
        check("7 final 非布尔 → 400 bad_final",
              code == 400 and body.get("code") == "bad_final", f"{code} {body}")
        code, body = post(url, {"msg_id": "fid-5", "text": "x", "final": "true"})
        check("7 final 的 \"true\" 字符串被容忍成布尔",
              code == 200 and stored("fid-5").get("final") is True, f"{code} {body}")
        code, body = post(url, {"msg_id": "fid-6", "text": "x", "seq": -1})
        check("7 seq 负数 → 400 bad_seq",
              code == 400 and body.get("code") == "bad_seq", f"{code} {body}")
        code, body = post(url, {"msg_id": "fid-7", "text": "x", "seq": "2"})
        check("7 seq 的数字字符串被容忍成整数",
              code == 200 and stored("fid-7").get("seq") == 2, f"{code} {body}")
        code, body = post(url, {"msg_id": "fid-7b", "text": "x", "seq": "abc"})
        check("7 seq 非数字字符串 → 400 bad_seq",
              code == 400 and body.get("code") == "bad_seq", f"{code} {body}")
        # 普通来信不该被伪造出 final
        code, body = post(url, {"msg_id": "fid-8", "text": "普通信"})
        wait_for(lambda: stored("fid-8"))
        check("8 普通来信没有 final 字段", "final" not in stored("fid-8"),
              str(stored("fid-8"))[:200])
    finally:
        srv.shutdown()
        srv.worker.stop()
        decoy.srv.shutdown()
        shutil.rmtree(tmp, ignore_errors=True)

    print(f"\n{'ALL PASS' if not FAILS else 'FAILED: ' + ', '.join(FAILS)}")
    return 1 if FAILS else 0


if __name__ == "__main__":
    raise SystemExit(main())
