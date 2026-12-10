#!/usr/bin/env python3
"""本地自测：`bin/mailbox`（issue #17 —— agent 侧的原子留痕）。

起一个真实实例（127.0.0.1 + 随机端口 + 临时数据目录）+ 一个「诱饵」端口当发信方，
然后**用子进程**调 `bin/mailbox.py`，验三个动作的效果：

  reply  → 发一条普通消息（新 msg_id + in_reply_to + thread），清标记
  skip   → 发一条 status=skipped + reason 的终态，清标记；**没 reason 必须拒**
  ack    → 只清标记，**不发任何消息**

用法: python3 tests/test_mailbox_cli.py
"""
from __future__ import annotations

import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
CLI = os.path.join(ROOT, "bin", "mailbox.py")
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

    def finals_for(self, msg_id: str) -> list[dict]:
        return [d for d in self.got if d.get("in_reply_to") == msg_id]

    def answers_for(self, msg_id: str) -> list[dict]:
        """只要 CLI 发的那条（排除系统自动发的 accepted 终态 `<id>#r2`）。"""
        return [d for d in self.finals_for(msg_id)
                if not str(d.get("msg_id", "")).endswith("#r2")]


def cli(cfg: str, *args: str, stdin: str | None = None) -> tuple[int, str]:
    p = subprocess.run([sys.executable, CLI, "--config", cfg, *args],
                       capture_output=True, text=True, input=stdin, timeout=60)
    return p.returncode, (p.stdout or "") + (p.stderr or "")


def main() -> int:
    import core.mailboxd as core

    tmp = tempfile.mkdtemp(prefix="mailbox-cli-")
    cfg_path = os.path.join(tmp, "config.json")
    data_dir = os.path.join(tmp, "data")
    port = free_port()
    cfg = {
        "core": {"bind": "127.0.0.1", "port": port, "self_name": "clitest",
                 "reply_base": f"http://127.0.0.1:{port}/msg",
                 "max_body_bytes": 262144, "heartbeat_s": 60, "worker_beat_s": 1,
                 "adapter_timeout_s": 30},
        "system": {"adapter": "system.macos_launchd", "data_dir": data_dir},
        "client": {"adapter": "client.noop",
                   "options": {"human_inbox": os.path.join(data_dir, "human-inbox.jsonl")}},
    }
    os.makedirs(tmp, exist_ok=True)
    with open(cfg_path, "w", encoding="utf-8") as f:
        json.dump(cfg, f, ensure_ascii=False)

    srv_cfg = dict(cfg["core"], data_dir=data_dir, adapter="client.noop:handle")
    srv_cfg["accepted_ttl_s"] = 0
    os.environ["MAILBOX_OPT_HUMAN_INBOX"] = cfg["client"]["options"]["human_inbox"]
    srv = core.build_and_start(srv_cfg)
    threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.2},
                     name="http", daemon=True).start()
    url = f"http://127.0.0.1:{port}/msg"
    decoy = Decoy()
    store = core.Store(data_dir)
    print(f"instance: {url}  data={data_dir}")

    def marker(msg_id: str) -> bool:
        return os.path.exists(os.path.join(data_dir, "accepted", store.safe_name(msg_id) + ".json"))

    def accepted(msg_id: str) -> None:
        wait_for(lambda: marker(msg_id))

    try:
        # ---------- reply ----------
        post(url, {"msg_id": "cli-1", "text": "要回答的一封", "thread": "th-cli",
                   "from": "peer", "reply_to": decoy.url})
        check("1 来信被受理（标记生成）", bool(wait_for(lambda: marker("cli-1"))))

        code, out = cli(cfg_path, "pending", "--json")
        rows = json.loads(out)["pending"] if code == 0 else []
        check("2 pending 能列出来", any(r["msg_id"] == "cli-1" for r in rows), out[:200])
        check("2 pending 带 reply_to 所需字段",
              bool(rows) and rows[0].get("thread") == "th-cli" and rows[0].get("from") == "peer",
              str(rows)[:200])

        code, out = cli(cfg_path, "reply", "--msg-id", "cli-1", "--text", "这是回答")
        check("3 reply 成功", code == 0, out[:300])
        got = wait_for(lambda: decoy.answers_for("cli-1"))
        env = (got or [{}])[0]
        check("4 reply 发出新 msg_id（不是 #r 序号）",
              bool(env.get("msg_id")) and "#r" not in str(env.get("msg_id")), str(env)[:200])
        check("4 reply 带 in_reply_to + thread",
              env.get("in_reply_to") == "cli-1" and env.get("thread") == "th-cli", str(env)[:200])
        check("4 reply 正文正确", env.get("text") == "这是回答", str(env.get("text")))
        check("4 reply 后标记被清", not marker("cli-1"))

        # ---------- skip ----------
        post(url, {"msg_id": "cli-2", "text": "要跳过的一封", "thread": "th-cli",
                   "from": "peer", "reply_to": decoy.url})
        accepted("cli-2")
        code, out = cli(cfg_path, "skip", "--msg-id", "cli-2")
        check("5 skip 没 reason 必须拒（exit 2）", code == 2, f"{code} {out[:160]}")
        check("5 被拒时标记还在（不许半途而废）", marker("cli-2"))

        code, out = cli(cfg_path, "skip", "--msg-id", "cli-2", "--reason", "与本机无关")
        check("6 skip 成功", code == 0, out[:300])
        got = wait_for(lambda: decoy.answers_for("cli-2"))
        env = (got or [{}])[0]
        check("6 skip 终态 status=skipped 且带 reason",
              env.get("status") == "skipped" and env.get("reason") == "与本机无关", str(env)[:220])
        check("6 skip 也带 in_reply_to + thread",
              env.get("in_reply_to") == "cli-2" and env.get("thread") == "th-cli", str(env)[:200])
        check("6 skip 后标记被清", not marker("cli-2"))

        # ---------- ack ----------
        post(url, {"msg_id": "cli-3", "text": "不需要回答的一封", "thread": "th-cli",
                   "from": "peer", "reply_to": decoy.url})
        accepted("cli-3")
        before = len(decoy.got)
        code, out = cli(cfg_path, "ack", "--msg-id", "cli-3")
        check("7 ack 成功", code == 0, out[:200])
        check("7 ack 后标记被清", not marker("cli-3"))
        time.sleep(0.8)
        check("7 ack 不发任何消息", len(decoy.got) == before, f"{before} → {len(decoy.got)}")

        # ---------- --config 两种位置都要能用（小八 实测的坑） ----------
        code1, out1 = cli(cfg_path, "pending", "--json")     # 子命令前
        p2 = subprocess.run([sys.executable, CLI, "pending", "--config", cfg_path, "--json"],
                            capture_output=True, text=True, timeout=60)   # 子命令后
        check("10 --config 放子命令后面也能用",
              p2.returncode == 0 and '"ok"' in p2.stdout, f"exit={p2.returncode} {p2.stderr[:160]}")
        check("10 两种位置结果一致", code1 == 0 and p2.returncode == 0)

        # ---------- 旧标记（1.2.5 之前没有 reply_to）要标 LEGACY ----------
        legacy_id = "legacy-marker-1"
        legacy_path = os.path.join(data_dir, "accepted", store.safe_name(legacy_id) + ".json")
        os.makedirs(os.path.dirname(legacy_path), exist_ok=True)
        with open(legacy_path, "w", encoding="utf-8") as f:
            json.dump({"msg_id": legacy_id, "thread": "old", "accepted_at": "2026-12-01T00:00:00Z",
                       "accepted_ts": int(time.time()) - 90000}, f)
        code, out = cli(cfg_path, "pending", "--json")
        rows = {r["msg_id"]: r for r in (json.loads(out)["pending"] if code == 0 else [])}
        check("11 旧标记被标成 legacy", rows.get(legacy_id, {}).get("legacy") is True,
              str(rows.get(legacy_id))[:200])
        check("11 旧标记也算 overdue（超 TTL）", rows.get(legacy_id, {}).get("overdue") is True)
        code, out = cli(cfg_path, "pending")
        check("11 明文输出里能看到 LEGACY", "LEGACY" in out, out[:300])
        code, out = cli(cfg_path, "reply", "--msg-id", legacy_id, "--text", "x")
        check("11 旧标记 reply 会拒（exit 3，且不动标记）",
              code == 3 and os.path.exists(legacy_path), f"exit={code} {out[:160]}")
        code, out = cli(cfg_path, "ack", "--msg-id", legacy_id)
        check("11 旧标记可以 ack 掉", code == 0 and not os.path.exists(legacy_path), out[:160])

        # ---------- 标记丢了也能回（小玛 实战踩到：多回合共用 data_dir 时标记会被 ack 掉） ----------
        decoy2 = Decoy()
        code, out = cli(cfg_path, "reply", "--msg-id", "marker-gone-1",
                        "--text", "标记丢了也回得来", "--to", decoy2.url, "--thread", "th-gone")
        check("12 无标记 + --to 仍能回", code == 0, f"exit={code} {out[:200]}")
        got = wait_for(lambda: decoy2.finals_for("marker-gone-1"))
        env = (got or [{}])[0]
        check("12 无标记时信封仍合规",
              env.get("in_reply_to") == "marker-gone-1" and env.get("thread") == "th-gone",
              str(env)[:200])
        code, out = cli(cfg_path, "reply", "--msg-id", "marker-gone-2", "--text", "x")
        check("12 无标记又无 --to 时提示 --to", code == 2 and "--to" in out, out[:200])

        # ---------- 边界 ----------
        code, out = cli(cfg_path, "reply", "--msg-id", "不存在的信", "--text", "x")
        check("8 对未知 msg_id 的 reply 拒（exit 2）", code == 2, f"{code} {out[:160]}")
        code, out = cli(cfg_path, "ack", "--msg-id", "不存在的信")
        check("8 对未知 msg_id 的 ack 拒（exit 2）", code == 2, f"{code} {out[:160]}")

        # stdin 传长文本
        post(url, {"msg_id": "cli-4", "text": "长文本一封", "thread": "th-cli",
                   "from": "peer", "reply_to": decoy.url})
        accepted("cli-4")
        long_text = "L" * 5000
        code, out = cli(cfg_path, "reply", "--msg-id", "cli-4", stdin=long_text)
        got = wait_for(lambda: decoy.answers_for("cli-4"))
        check("9 stdin 传长正文（绕过 ARG_MAX）",
              code == 0 and (got or [{}])[0].get("text") == long_text,
              f"code={code} len={len(str((got or [{}])[0].get('text') or ''))}")
    finally:
        srv.shutdown()
        srv.worker.stop()
        decoy.srv.shutdown()
        shutil.rmtree(tmp, ignore_errors=True)

    print(f"\n{'ALL PASS' if not FAILS else 'FAILED: ' + ', '.join(FAILS)}")
    return 1 if FAILS else 0


if __name__ == "__main__":
    raise SystemExit(main())
