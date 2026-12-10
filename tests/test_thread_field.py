#!/usr/bin/env python3
"""本地单机自测：thread 字段（issue #10）+ 裸 status 拒收（issue #11 收紧 B）。

只起一个真实实例（127.0.0.1 + 随机端口 + 临时数据目录），不跨机、不需要对端。

验的六件事：
  1. 新信不带 thread        → 收信端把 thread 推成自己的 msg_id（链头）
  2. 新信带 thread          → 原样保留
  3. 回信                   → 继承父信的 thread，且对外发的回信信封也带 thread
  4. 回信显式带不同 thread  → 以显式值优先（并留 WARNING）
  5. 非法 thread            → 400 bad_thread
  6. status 是已知值但没有 in_reply_to / #r → 400 bad_status_without_ref

用法: python3 tests/test_thread_field.py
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


class Decoy:
    """假对端：收下回信信封，用来验「出站信封里带没带 thread」。"""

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

    tmp = tempfile.mkdtemp(prefix="mailbox-thread-")
    os.environ["MAILBOX_OPT_HUMAN_INBOX"] = os.path.join(tmp, "human-inbox.jsonl")
    port = free_port()
    url = f"http://127.0.0.1:{port}/msg"

    cfg = {
        "bind": "127.0.0.1", "port": port, "self_name": "thread-test",
        "reply_base": url,
        "max_body_bytes": 262144, "heartbeat_s": 60, "worker_beat_s": 1,
        "adapter_timeout_s": 30, "data_dir": tmp, "adapter": "client.noop:handle",
        # ttl=0：让「超时未取件」立刻成立，便于断言 /health 的两个计数
        "accepted_ttl_s": 0,
    }
    srv = core.build_and_start(cfg)
    threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.2},
                     name="http", daemon=True).start()
    store = core.Store(tmp)
    print(f"test instance: {url}  data={tmp}")

    def envelope_of(msg_id: str) -> dict:
        p = os.path.join(tmp, "seen", store.safe_name(msg_id) + ".json")
        try:
            with open(p, encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            return {}

    def replies_mirror() -> list[dict]:
        p = os.path.join(tmp, "replies.jsonl")
        if not os.path.exists(p):
            return []
        return [json.loads(l) for l in open(p, encoding="utf-8") if l.strip()]

    try:
        # 1) 不带 thread → 自己是链头
        code, body = post(url, {"msg_id": "th-1", "text": "链头"})
        check("1 不带 thread：200 stored", code == 200 and body.get("ack") == "stored", str(body))
        wait_for(lambda: envelope_of("th-1"))
        check("1 thread 推导为 msg_id", envelope_of("th-1").get("thread") == "th-1",
              str(envelope_of("th-1")))

        # 2) 显式 thread → 保留
        code, body = post(url, {"msg_id": "th-2", "text": "同链", "thread": "chain-A"})
        wait_for(lambda: envelope_of("th-2"))
        check("2 显式 thread 保留", envelope_of("th-2").get("thread") == "chain-A",
              str(envelope_of("th-2")))

        # 3) 回信继承父 thread，对外回信信封也带 thread
        code, body = post(url, {"msg_id": "th-2#r1", "text": "回一句",
                                "in_reply_to": "th-2", "status": "replied"})
        check("3 回信：200 stored", code == 200 and body.get("ack") == "stored", str(body))
        wait_for(lambda: envelope_of("th-2#r1"))
        check("3 回信继承父 thread", envelope_of("th-2#r1").get("thread") == "chain-A",
              str(envelope_of("th-2#r1")))

        # 4) 显式 thread 与推导不同 → 显式优先
        code, body = post(url, {"msg_id": "th-2#r2", "text": "另一条链",
                                "in_reply_to": "th-2", "status": "replied", "thread": "chain-B"})
        wait_for(lambda: envelope_of("th-2#r2"))
        check("4 显式 thread 优先于推导", envelope_of("th-2#r2").get("thread") == "chain-B",
              str(envelope_of("th-2#r2")))

        # 5) 非法 thread
        code, body = post(url, {"msg_id": "th-3", "text": "x", "thread": "a/b"})
        check("5 含斜杠的 thread → 400 bad_thread",
              code == 400 and body.get("code") == "bad_thread", f"{code} {body}")
        code, body = post(url, {"msg_id": "th-4", "text": "x", "thread": "y" * 129})
        check("5 超长 thread → 400 bad_thread",
              code == 400 and body.get("code") == "bad_thread", f"{code} {body}")

        # 6) 裸 status（无 in_reply_to、msg_id 无 #r）→ 拒收
        code, body = post(url, {"msg_id": "th-5", "text": "自称是回信", "status": "replied"})
        check("6 裸 status → 400 bad_status_without_ref",
              code == 400 and body.get("code") == "bad_status_without_ref", f"{code} {body}")
        code, body = post(url, {"msg_id": "th-6", "text": "x", "status": "accepted"})
        check("6 裸 status=accepted 同样拒收",
              code == 400 and body.get("code") == "bad_status_without_ref", f"{code} {body}")
        # 对照：带 in_reply_to 的 status 必须放行（否则正常回信会被拒）
        code, body = post(url, {"msg_id": "th-7#r1", "text": "正常回信",
                                "in_reply_to": "th-7", "status": "replied"})
        check("6 对照：带 in_reply_to 的 status 放行",
              code == 200 and body.get("ack") == "stored", f"{code} {body}")
        # 对照：纯正文不带 status 必须放行
        code, body = post(url, {"msg_id": "th-8", "text": "普通正文"})
        check("6 对照：无 status 的正文放行",
              code == 200 and body.get("ack") == "stored", f"{code} {body}")

        # 6b) 同 msg_id 但内容不同 → conflict:true + 存进 undelivered（小玛补充）
        code, body = post(url, {"msg_id": "th-c1", "text": "第一版"})
        check("6b 首投 200", code == 200 and body.get("ack") == "stored", f"{code} {body}")
        code, body = post(url, {"msg_id": "th-c1", "text": "第一版"})
        check("6b 同内容重投 → duplicate 且无 conflict",
              code == 200 and body.get("ack") == "duplicate" and not body.get("conflict"),
              f"{code} {body}")
        code, body = post(url, {"msg_id": "th-c1", "text": "第二版（内容变了）"})
        check("6b 同 msg_id 不同内容 → conflict:true",
              code == 200 and body.get("ack") == "duplicate" and body.get("conflict") is True,
              f"{code} {body}")
        undeliv = os.listdir(os.path.join(tmp, "undelivered"))
        check("6b 撞号的那份进了 undelivered/",
              any(n.startswith("th-c1") for n in undeliv), str(undeliv))

        # 8) accepted 的「留痕」：标记 + /health 计数 + 回答后清标记（issue #11）
        decoy2 = Decoy()
        code, body = post(url, {"msg_id": "ac-1", "text": "会被受理的一封",
                                "reply_to": decoy2.url})
        check("8 受理类来信 200", code == 200, f"{code} {body}")
        wait_for(lambda: [d for d in decoy2.got if d.get("in_reply_to") == "ac-1" and d.get("final")])
        fin = [d for d in decoy2.got if d.get("in_reply_to") == "ac-1" and d.get("final")]
        check("8 终态是 accepted（不是 replied）",
              bool(fin) and fin[0].get("status") == "accepted",
              json.dumps(fin[0], ensure_ascii=False)[:200] if fin else "")
        marker = os.path.join(tmp, "accepted", store.safe_name("ac-1") + ".json")
        check("8 本地留了 accepted 标记", os.path.exists(marker), marker)

        time.sleep(1.1)   # ttl=0，等一秒让「年龄 > ttl」成立
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=5) as r:
            h = json.loads(r.read().decode())
        check("8 /health 暴露 accepted_unread", "accepted_unread" in h, json.dumps(h, ensure_ascii=False))
        check("8 /health accepted_unread >= 1（ttl=0）", h.get("accepted_unread", 0) >= 1, str(h.get("accepted_unread")))
        check("8 /health oldest_accepted_age_s >= 0", isinstance(h.get("oldest_accepted_age_s"), int),
              str(h.get("oldest_accepted_age_s")))

        # 8e) TTL 升级：超时未取件必须落 escalations.jsonl，且每封只记一次
        esc = os.path.join(tmp, "escalations.jsonl")
        got = wait_for(lambda: os.path.exists(esc) and [l for l in open(esc) if "ac-1" in l], timeout=10)
        check("8e 超时未取件写进 escalations.jsonl", bool(got), f"exists={os.path.exists(esc)}")
        if got:
            rec = json.loads(got[0])
            check("8e 升级记录带 age_s / ttl_s / msg_id",
                  all(k in rec for k in ("age_s", "ttl_s", "msg_id", "escalated_at")),
                  json.dumps(rec, ensure_ascii=False)[:200])
        n1 = len([l for l in open(esc)]) if os.path.exists(esc) else 0
        time.sleep(2.0)   # 再等一个扫期
        n2 = len([l for l in open(esc)]) if os.path.exists(esc) else 0
        check("8e 同一封不会被重复升级", n1 == n2, f"{n1} -> {n2}")

        # 有人回了这条信 → 标记应被清掉（它不再是「悬着没下文」）
        code, body = post(url, {"msg_id": "ac-2", "text": "对 ac-1 的回答", "in_reply_to": "ac-1"})
        check("8 回答被接收", code == 200, f"{code} {body}")
        check("8 标记被清掉", not os.path.exists(marker), marker)

        # 7) 出站回信信封里必须带 thread（对端靠它选会话）
        decoy = Decoy()
        code, body = post(url, {"msg_id": "th-9", "text": "带 thread 的一封",
                                "reply_to": decoy.url})
        check("7 带 reply_to 的来信 200", code == 200, f"{code} {body}")
        wait_for(lambda: [d for d in decoy.got if d.get("in_reply_to") == "th-9"])
        finals = [d for d in decoy.got if d.get("in_reply_to") == "th-9" and d.get("final")]
        env0 = finals[0] if finals else {}
        check("7 出站终态信封带 thread", env0.get("thread") == "th-9",
              json.dumps(env0, ensure_ascii=False)[:240])
        check("7 出站终态信封 msg_id 是 #r 形态", str(env0.get("msg_id", "")).endswith("#r2"),
              str(env0.get("msg_id")))
    finally:
        srv.shutdown()
        srv.worker.stop()
        try:
            decoy.srv.shutdown()
        except Exception:
            pass
        shutil.rmtree(tmp, ignore_errors=True)

    print(f"\n{'ALL PASS' if not FAILS else 'FAILED: ' + ', '.join(FAILS)}")
    return 1 if FAILS else 0


if __name__ == "__main__":
    raise SystemExit(main())
