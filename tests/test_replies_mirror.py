#!/usr/bin/env python3
"""本地单机自测：回信可见性（data/replies.jsonl）。

只起一个真实实例（127.0.0.1 + 随机端口 + 临时数据目录），不需要对端、不需要网络。
验两件事：
  1. 普通来信照旧交给 client adapter（noop → human-inbox）；
  2. 「回信」（in_reply_to 非空）照旧**不**交给 adapter、**不**产生终态，
     但必须镜像进 data/replies.jsonl —— 否则答案无人可读。

用法: python3 tests/test_replies_mirror.py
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


def main() -> int:
    import core.mailboxd as core

    tmp = tempfile.mkdtemp(prefix="mailbox-replies-")
    human_inbox = os.path.join(tmp, "human-inbox.jsonl")
    os.environ["MAILBOX_OPT_HUMAN_INBOX"] = human_inbox      # 唯一约定：MAILBOX_OPT_*

    # 先占一个空闲端口：终态回信要投回 reply_base，端口 0 会让回信投到无效地址
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]

    cfg = {
        "bind": "127.0.0.1", "port": port, "self_name": "test-self",
        "reply_base": f"http://127.0.0.1:{port}/msg",
        "max_body_bytes": 262144, "heartbeat_s": 60, "worker_beat_s": 1,
        "adapter_timeout_s": 30, "data_dir": tmp, "adapter": "client.noop:handle",
    }
    srv = core.build_and_start(cfg)
    url = f"http://127.0.0.1:{port}/msg"
    threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.2},
                     name="http", daemon=True).start()
    print(f"test instance: {url}  data={tmp}")

    try:
        # 1) 普通来信：交给 adapter（noop 落人工收件箱）
        code1, body1 = post(url, {"msg_id": "t-normal-1", "text": "普通来信", "from": "peer"})
        check("普通来信 200 + ack=stored", code1 == 200 and body1.get("ack") == "stored",
              f"{code1} {body1}")

        # 2) 回信：铁律不变（不处理、不产生终态），但必须镜像
        reply_env = {"msg_id": "t-normal-1#r1", "text": "这是答案正文",
                     "in_reply_to": "t-normal-1", "status": "replied", "from": "peer"}
        code2, body2 = post(url, reply_env)
        check("回信 200 + ack=stored", code2 == 200 and body2.get("ack") == "stored",
              f"{code2} {body2}")

        replies_path = os.path.join(tmp, "replies.jsonl")
        mine = lambda: [r for r in read_jsonl(replies_path) if r.get("msg_id") == "t-normal-1#r1"]
        wait_for(mine)
        got = mine()
        mirror = got[0] if got else {}
        check("回信镜像进 data/replies.jsonl", bool(got), f"exists={os.path.exists(replies_path)}")
        check("镜像保留 msg_id / in_reply_to / 正文",
              mirror.get("msg_id") == "t-normal-1#r1"
              and mirror.get("in_reply_to") == "t-normal-1"
              and mirror.get("text") == "这是答案正文",
              json.dumps(mirror, ensure_ascii=False)[:200])
        check("镜像带 _received_at", bool(mirror.get("_received_at")))

        # 3) 回信不得进适配器：human-inbox 里只该有普通来信
        wait_for(lambda: [r for r in read_jsonl(human_inbox) if r.get("msg_id") == "t-normal-1"])
        inbox_ids = [r.get("msg_id") for r in read_jsonl(human_inbox)]
        check("普通来信进了人工收件箱", "t-normal-1" in inbox_ids, str(inbox_ids))
        check("回信没有进人工收件箱（铁律：不交给 adapter）",
              "t-normal-1#r1" not in inbox_ids, str(inbox_ids))

        # 4) 回信只镜像一次：重复投递不重复写镜像（幂等闸门在前）
        code3, body3 = post(url, reply_env)
        check("同 msg_id 重投回 duplicate", code3 == 200 and body3.get("ack") == "duplicate",
              f"{code3} {body3}")
        time.sleep(0.3)
        check("重复投递不会重复写镜像", len(mine()) == 1, f"lines_for_this_id={len(mine())}")

        # 5) /health 干净：回信没有产生终态投递，队列也清空
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=10) as r:
            health = json.loads(r.read().decode())
        check("health: ok / pending 0 / undelivered 0",
              health.get("ok") is True and health.get("pending") == 0
              and health.get("undelivered") == 0, json.dumps(health, ensure_ascii=False))
        # 注意：noop 的终态回信也会投回本机（reply_base = 自己），所以 processed/ 里
        # 还会多出自回信 —— 它们同样是「回信」，同样只镜像、不处理，属预期。
        names = os.listdir(os.path.join(tmp, "processed"))
        check("processed/ 收到对端两封", sum(1 for n in names if n.endswith(".json")) >= 2, str(names))
    finally:
        srv.shutdown()
        srv.worker.stop()
        shutil.rmtree(tmp, ignore_errors=True)

    print(f"\n{'ALL PASS' if not FAILS else 'FAILED: ' + ', '.join(FAILS)}")
    return 1 if FAILS else 0


if __name__ == "__main__":
    raise SystemExit(main())
