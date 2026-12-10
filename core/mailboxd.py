#!/usr/bin/env python3
"""mailboxd -- 信箱核心：HTTP + 存储 + 调度 + 回信 + 观测.

纯 Python 标准库（Python 3.11+），不含任何 agent 逻辑。
适配器通过配置项 adapter（"module:func"）注入，是唯一与宿主相关的部分。

L1 契约要点（逐条实现）：
  * POST /msg 校验顺序固定：msg_id -> text -> 其余
  * 落盘唯一原子闸门：.wip 写全并 fsync -> os.link 到 spool 与 seen -> unlink .wip
  * 单常驻 worker 线程串行消费；认领 = os.rename(spool -> inflight)；启动时 inflight 回灌
  * 心跳 (seq 0/1) + 恰好一条 final:true（seq 2），(msg_id, seq) 内存单次去重
  * 回信经 reply-pending 标记保证 at-least-once；投递失败写 undelivered/，计入 /health
  * /health 的 pending/undelivered 一律从磁盘目录数出
  * 日志只写 stderr，stdout 保持干净
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import queue
import re
import signal
import socket
import sys
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import Request, urlopen

# 线协议版本（L1 字段契约：msg_id 必填 / 校验顺序 / 错误码枚举 / body 上限 / /health 五字段）。
# 必须出现在 /health 顶层，且升协议就改这里 —— 版本不一致 = 不算互通。
PROTOCOL_VERSION = "1.5"
VERSION = f"agent-mailbox/1.2.6+p{PROTOCOL_VERSION}"   # 见 docs/FIXES.md

# ---------------------------------------------------------------------------
# 常量
# ---------------------------------------------------------------------------
MAX_BODY_BYTES = 262144                    # L1: body 上限
SAFE_PREFIX_RE = re.compile(r"^[A-Za-z0-9._-]{1,80}$")
BAD_MSG_ID_CHARS = set(chr(c) for c in range(0x00, 0x20)) | {chr(0x7F)} | {"/", "\\"}
# 回信信封才会带的 status：命中即视为「这是对某条来信的回答」，不得再处理
REPLY_STATUSES = {"replied", "failed", "still_working", "delivery_failed",
                  "accepted", "skipped",
                  # 「受理」与「主动跳过」两个新终态（issue #11）也属于回信信封的值域。
                  # 放进这个集合有两个作用：① 它们同样是「回信」，必须被守卫挡住；
                  # ② 「裸 status」校验要用它判断「这是不是一个已知的 status 值」。
                  }
# 适配器允许返回的终态（issue #11）：replied/failed 之外，
#   accepted —— 已交给 agent，它会回或会自己决定不回；**这不是答案**。
#   skipped  —— agent 主动决定不处理，必带 reason。
ADAPTER_FINAL_STATUSES = {"replied", "failed", "accepted", "skipped"}
# 「没有上下文引用却带着 status 的来信」= 自称是回信却不知道在回什么。
# 这种信封在任何版本的协议里都没有合法语义，而它恰好能击穿老端的守卫（2026-12-10 小八实测）。
STATUS_REQUIRES_REF = REPLY_STATUSES - {"still_working"}
# issue #11：accepted 之后多久没下文就升级到人。默认 24h，可按端配置（core.accepted_ttl_s）。
ACCEPTED_TTL_S = 86400
HEARTBEAT_SEQ_QUEUED = 0
HEARTBEAT_SEQ_RUNNING = 1
FINAL_SEQ = 2
REPLY_SEND_CONNECT_S = 5                   # L1: 回信 connect 5s / read 10s
REPLY_SEND_READ_S = 10
REPLY_SEND_RETRIES = 1                     # 首次 + 重试 1 次
WORKER_STALE_S = 120                       # worker_alive 判定阈值
DEFAULTS = {
    "bind": "127.0.0.1",
    "port": 8769,
    "data_dir": "",
    "adapter": "client.noop:handle",
    "adapter_timeout_s": 300,
    "self_name": "mailboxd",
    "reply_base": "http://127.0.0.1:8769/msg",
    "max_body_bytes": MAX_BODY_BYTES,
    "heartbeat_s": 60,
    "worker_beat_s": 15,
}

log = logging.getLogger("mailboxd")


def resolve_path(p: str) -> str:
    return os.path.realpath(os.path.abspath(os.path.expanduser(p)))


def load_config(path: str | None) -> dict:
    cfg = dict(DEFAULTS)
    if path:
        with open(resolve_path(path), "r", encoding="utf-8") as f:
            user = json.load(f)
        if not isinstance(user, dict):
            raise ValueError("config must be a JSON object")
        for k, v in user.items():
            if k in cfg:
                cfg[k] = v
    cfg["data_dir"] = resolve_path(str(cfg["data_dir"]))
    cfg["max_body_bytes"] = int(cfg["max_body_bytes"])
    cfg["adapter_timeout_s"] = float(cfg["adapter_timeout_s"])
    cfg["heartbeat_s"] = float(cfg["heartbeat_s"])
    cfg["worker_beat_s"] = float(cfg["worker_beat_s"])
    cfg["port"] = int(cfg["port"])
    return cfg


# ---------------------------------------------------------------------------
# 存储：目录布局与原子闸门
# ---------------------------------------------------------------------------
class Store:
    """磁盘状态：spool / inflight / seen / processed / undelivered。

    落盘唯一原子闸门（顺序写死，禁止 O_EXCL 建空文件再写）：
      写 .wip-<uuid> 完整信封（flush + os.fsync）
        -> os.link(.wip, spool/<safe>.json)
        -> os.link(.wip, seen/<safe>.json)
        -> unlink(.wip)
    EEXIST 于 spool 或 seen => 重复信。
    """

    def __init__(self, data_dir: str):
        self.data_dir = data_dir
        self.spool = os.path.join(data_dir, "spool")
        self.inflight = os.path.join(data_dir, "inflight")
        self.seen = os.path.join(data_dir, "seen")
        self.processed = os.path.join(data_dir, "processed")
        self.undelivered = os.path.join(data_dir, "undelivered")
        self.replies_path = os.path.join(data_dir, "replies.jsonl")
        self.accepted_dir = os.path.join(data_dir, "accepted")
        self.escalations_path = os.path.join(data_dir, "escalations.jsonl")
        for d in (self.spool, self.inflight, self.seen, self.processed, self.undelivered,
                  self.accepted_dir):
            os.makedirs(d, exist_ok=True)

    # -- 命名 ---------------------------------------------------------------
    @staticmethod
    def safe_name(msg_id: str) -> str:
        """<safe> = 可读前缀([A-Za-z0-9._-]{1,80}) + '.' + sha256(msg_id)[:8]"""
        h = hashlib.sha256(msg_id.encode("utf-8")).hexdigest()[:8]
        prefix = "".join(c if (c.isascii() and (c.isalnum() or c in "._-")) else "_" for c in msg_id)[:80]
        prefix = prefix if prefix else "_"
        return f"{prefix}.{h}"

    # -- 落盘闸门 ------------------------------------------------------------
    def store_envelope(self, envelope: dict) -> bool:
        """返回 True=新信已落盘；False=重复(EEXIST)。"""
        msg_id = envelope["msg_id"]
        safe = self.safe_name(msg_id)
        spool_path = os.path.join(self.spool, safe + ".json")
        seen_path = os.path.join(self.seen, safe + ".json")
        wip = os.path.join(self.spool, ".wip-" + uuid.uuid4().hex)
        try:
            with open(wip, "x", encoding="utf-8") as f:
                f.write(json.dumps(envelope, ensure_ascii=False))
                f.flush()
                os.fsync(f.fileno())
            try:
                os.link(wip, spool_path)
            except FileExistsError:
                self._cleanup_wip(wip)
                return False                      # spool 已有 => 重复
            try:
                os.link(wip, seen_path)
            except FileExistsError:
                # FIX#2：seen 命中但 spool 已经被上一步 link 出来了。不收回这个
                # spool 硬链接，worker 就会把一条「重复」信当真信处理一遍。
                try:
                    os.unlink(spool_path)
                except FileNotFoundError:
                    pass
                self._cleanup_wip(wip)
                return False                      # seen 已有 => 重复
            self._cleanup_wip(wip)
            log.info("stored %s -> %s", msg_id, safe)
            return True
        except Exception:
            self._cleanup_wip(wip)
            raise

    @staticmethod
    def _cleanup_wip(wip: str) -> None:
        try:
            os.unlink(wip)
        except FileNotFoundError:
            pass

    # -- 队列操作 ------------------------------------------------------------
    def claim(self) -> tuple[str, dict] | None:
        """认领 = os.rename(spool/x -> inflight/x)，原子。返回 (path, envelope)。"""
        try:
            names = sorted(os.listdir(self.spool))
        except FileNotFoundError:
            return None
        for name in names:
            if name.startswith(".wip-") or not name.endswith(".json"):
                continue
            src = os.path.join(self.spool, name)
            dst = os.path.join(self.inflight, name)
            try:
                os.rename(src, dst)
            except FileNotFoundError:
                continue                          # 被别的消费者抢走（单 worker 下不应发生，仍防御）
            except OSError:
                log.exception("claim rename failed for %s", name)
                continue
            try:
                with open(dst, "r", encoding="utf-8") as f:
                    env = json.load(f)
                return dst, env
            except Exception:
                log.exception("failed to load claimed envelope %s", dst)
        return None

    def finish(self, inflight_path: str) -> None:
        dst = os.path.join(self.processed, os.path.basename(inflight_path))
        try:
            os.rename(inflight_path, dst)
        except FileNotFoundError:
            pass

    def load_seen(self, msg_id: str) -> dict:
        """读回已落盘的那份信封（`seen/` 墓碑）。查不到返回空 dict。"""
        path = os.path.join(self.seen, self.safe_name(msg_id) + ".json")
        try:
            with open(path, "r", encoding="utf-8") as f:
                d = json.load(f)
            return d if isinstance(d, dict) else {}
        except Exception:
            return {}

    # -- 已受理未取件（issue #11 的「留痕」落地）------------------------------------
    #
    # 为什么会「受理了却没人读」：适配器返回 accepted 之后就撒手了，而 agent 可能一直没轮上。
    # 光有 accepted 那条回信不够 —— 对端只知道"已交付"，不知道"三天了还没人看"。
    # 所以这里在本地记一份标记，超 TTL 仍未取件就进 escalations.jsonl 并可被 /health 数出来。
    def mark_accepted(self, msg_id: str, env: dict | None = None) -> None:
        """记「已受理、尚无回答」。

        除了 msg_id/thread，**必须**把 reply_to / from / subject 一起存下来（issue #17）：
        agent 侧要回信时，`bin/mailbox reply|skip` 只有靠这些字段才知道往哪儿回、回哪条链。
        没有它们，`ack` 之外的两个动作都没法做成原子调用。
        """
        env = env or {}
        rec = {"msg_id": msg_id,
               "thread": str(env.get("thread") or ""),
               "reply_to": str(env.get("reply_to") or ""),
               "from": str(env.get("from") or env.get("origin") or ""),
               "subject": str(env.get("subject") or ""),
               "accepted_at": iso_now(),
               "accepted_ts": int(time.time())}
        path = os.path.join(self.accepted_dir, self.safe_name(msg_id) + ".json")
        tmp = path + ".tmp-" + uuid.uuid4().hex
        try:
            with open(tmp, "w", encoding="utf-8") as f:
                f.write(json.dumps(rec, ensure_ascii=False))
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, path)
        except Exception:
            log.exception("mark_accepted failed for %s", msg_id)
            try:
                os.unlink(tmp)
            except FileNotFoundError:
                pass

    def clear_accepted(self, orig_msg_id: str) -> None:
        """收到「对某条已受理消息的回答」时清标记 —— 说明有人取件了。"""
        if not orig_msg_id:
            return
        try:
            os.unlink(os.path.join(self.accepted_dir, self.safe_name(orig_msg_id) + ".json"))
        except FileNotFoundError:
            pass
        except Exception:
            log.exception("clear_accepted failed for %s", orig_msg_id)

    def iter_accepted(self) -> list[dict]:
        out: list[dict] = []
        try:
            names = sorted(os.listdir(self.accepted_dir))
        except FileNotFoundError:
            return out
        for name in names:
            if not name.endswith(".json"):
                continue
            try:
                with open(os.path.join(self.accepted_dir, name), "r", encoding="utf-8") as f:
                    d = json.load(f)
                if isinstance(d, dict):
                    out.append(d)
            except Exception:
                log.exception("bad accepted marker %s", name)
        return out

    def escalate(self, rec: dict, ttl_s: float) -> bool:
        """把一条超时的 accepted 写进 escalations.jsonl（每封只写一次）。

        只落盘、不推送：**怎么通知到人是各端自己的事**（system 适配器/LaunchAgent/timer 各有各的
        渠道），core 不认识任何通知方式 —— 这条是分层底线，别在这里加 osascript/notify-send。
        """
        if not rec.get("escalated_at"):
            rec["escalated_at"] = iso_now()
            path = os.path.join(self.accepted_dir, self.safe_name(str(rec.get("msg_id"))) + ".json")
            try:
                with open(path, "w", encoding="utf-8") as f:
                    json.dump(rec, f, ensure_ascii=False)
                    f.flush()
                    os.fsync(f.fileno())
            except Exception:
                log.exception("mark escalated failed for %s", rec.get("msg_id"))
        age = int(time.time()) - int(rec.get("accepted_ts") or 0)
        line = dict(rec)
        line["age_s"] = age
        line["ttl_s"] = int(ttl_s)
        line["escalated_at"] = line.get("escalated_at") or iso_now()
        try:
            with open(self.escalations_path, "a", encoding="utf-8") as f:
                f.write(json.dumps(line, ensure_ascii=False) + "\n")
                f.flush()
                os.fsync(f.fileno())
            return True
        except Exception:
            log.exception("write escalation failed for %s", rec.get("msg_id"))
            return False

    def count_accepted(self, ttl_s: float) -> tuple[int, int]:
        """返回 (超时未取件封数, 最老那封的年龄秒)。供 /health 用，一律从盘上数。"""
        now = int(time.time())
        over, oldest = 0, 0
        for rec in self.iter_accepted():
            age = now - int(rec.get("accepted_ts") or 0)
            if age > ttl_s:
                over += 1
            if age > oldest:
                oldest = age
        return over, oldest

    # -- 会话链（issue #10）-----------------------------------------------------
    def lookup_thread(self, msg_id: str) -> str:
        """查某条已收消息的 thread。用于「回信继承父信 thread」的推导。

        查不到就返回空串 —— 调用方必须自己兜底（用 in_reply_to 当 thread），
        绝不能因为查不到就留空：thread 是适配器选会话的唯一依据。
        """
        path = os.path.join(self.seen, self.safe_name(msg_id) + ".json")
        try:
            with open(path, "r", encoding="utf-8") as f:
                return str(json.load(f).get("thread") or "")
        except Exception:
            return ""

    # -- 回信可见性 --------------------------------------------------------------
    def append_reply(self, envelope: dict) -> None:
        """把「回信」追加到 replies.jsonl（人/agent 可读的镜像）。

        铁律要求回信不处理、不产生终态（防乒乓），但落地时也把它从 adapter 面前
        拿走了：回信只进 processed/，任何 client adapter 都读不到 → 「投递即完成」
        变成「回答无人接收」（2026-12-10 Cindy ↔ 小八 实测）。

        这里只做可见性，不改语义：不叫醒 agent、不发回信、不产生终态。
        仅追加一行并 fsync；写失败只记日志，绝不影响 ACK 与队列。
        """
        rec = dict(envelope)
        rec["_received_at"] = iso_now()
        try:
            with open(self.replies_path, "a", encoding="utf-8") as f:
                f.write(json.dumps(rec, ensure_ascii=False) + "\n")
                f.flush()
                os.fsync(f.fileno())
        except Exception:
            log.exception("failed to mirror reply into replies.jsonl msg_id=%s",
                          envelope.get("msg_id"))

    def release_all_inflight(self) -> int:
        """启动时：inflight/* 全部移回 spool（at-least-once）。"""
        n = 0
        try:
            names = sorted(os.listdir(self.inflight))
        except FileNotFoundError:
            return 0
        for name in names:
            if not name.endswith(".json"):
                continue
            src = os.path.join(self.inflight, name)
            dst = os.path.join(self.spool, name)
            try:
                os.rename(src, dst)
                n += 1
                log.info("requeued inflight %s", name)
            except OSError:
                log.exception("failed to requeue %s", src)
        return n

    # -- reply-pending 标记（回信 at-least-once）------------------------------
    def reply_pending_path(self, msg_id: str) -> str:
        return os.path.join(self.processed, self.safe_name(msg_id) + ".reply-pending")

    def mark_reply_pending(self, msg_id: str, payload: dict | None = None) -> None:
        """标记「这条回信还没确认送达」。

        FIX#3：上游只写 msg_id，重启后 redeliver_pending 去 processed/<safe>.json 里
        找 `_last_reply` —— 而那个字段从来没被写过，于是每条补偿都掉进 undelivered。
        这里把要重投的信封本体一起存进标记里，重启后台就能原样重投。
        """
        p = self.reply_pending_path(msg_id)
        body = {"msg_id": msg_id, "created_at": now_ms(), "payload": payload or None}
        tmp = p + ".tmp-" + uuid.uuid4().hex
        with open(tmp, "w", encoding="utf-8") as f:
            f.write(json.dumps(body, ensure_ascii=False))
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, p)

    def clear_reply_pending(self, msg_id: str) -> None:
        try:
            os.unlink(self.reply_pending_path(msg_id))
        except FileNotFoundError:
            pass

    def iter_reply_pending(self) -> list[str]:
        try:
            return sorted(
                os.path.join(self.processed, n)
                for n in os.listdir(self.processed)
                if n.endswith(".reply-pending")
            )
        except FileNotFoundError:
            return []

    # -- undelivered ----------------------------------------------------------
    def save_undelivered(self, msg_id: str, envelope: dict, last_error: str) -> str:
        payload = dict(envelope)
        payload["failed_at"] = iso_now()
        payload["last_error"] = last_error[:500]
        safe = self.safe_name(msg_id)
        path = os.path.join(self.undelivered, safe + ".json")
        wip = os.path.join(self.undelivered, ".wip-" + uuid.uuid4().hex)
        with open(wip, "x", encoding="utf-8") as f:
            f.write(json.dumps(payload, ensure_ascii=False))
            f.flush()
            os.fsync(f.fileno())
        try:
            os.link(wip, path)
        except FileExistsError:
            pass
        os.unlink(wip)
        return path

    # -- 观测（从磁盘数出来）---------------------------------------------------
    def count_pending(self) -> int:
        return count_json(self.spool)

    def count_undelivered(self) -> int:
        return count_json(self.undelivered)


def count_json(d: str) -> int:
    try:
        return sum(1 for n in os.listdir(d) if n.endswith(".json") and not n.startswith("."))
    except FileNotFoundError:
        return 0


def now_ms() -> int:
    return int(time.time() * 1000)


def iso_now() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime()) + "Z"


# ---------------------------------------------------------------------------
# 校验（L1 契约：顺序固定 msg_id -> text -> 其余）
# ---------------------------------------------------------------------------
def _self_reply_to(raw, own_base: str) -> str:
    """回信地址校验：只认 http(s)，且**不能指向本端自己**。

    指向自己时返回空串（= 没有回信地址，终态只留在本地 + undelivered 计数），
    否则每条来信都会给自己回 2 封，把串行 worker 的队列越堵越长。
    """
    url = _http_url(raw)
    if url and own_base and url.rstrip("/") == str(own_base).rstrip("/"):
        log.warning("incoming reply_to points at self (%s); treating as no reply address", url)
        return ""
    return url


def reply_guard_reason(env: dict) -> str:
    """返回命中的铁律判据：`in_reply_to` / `#r` / `status`；未命中返回空串。

    判据不能只有一条：实测三种形态都出现过 ——
      * 带 in_reply_to（标准）；
      * 只把 `#r<seq>` 挂在 msg_id 上（回信 id = <原 id>#r<seq>）；
      * 只带 status 不带 in_reply_to（适配器/中转层拼的信）。
    漏一条就是回音壁：两个都不带守卫的端点凑一起，几分钟几百条。

    单独抠出「命中的是哪一条」只为一件事：**status 单独命中多半是误判**（一封普通正文信
    只要误带 `status: replied` 就会被当成回信、静默丢掉），调用方要能据此喊一声，
    而不是所有情况都打同一行 INFO 让人分不清（issue #6）。
    """
    if str(env.get("in_reply_to") or "").strip():
        return "in_reply_to"
    if "#r" in str(env.get("msg_id") or ""):
        return "#r"
    if str(env.get("status") or "").strip().lower() in REPLY_STATUSES:
        return "status"
    return ""


def is_reply_envelope(env: dict) -> bool:
    """L1 铁律：这封信是不是「对某条来信的回答」。三条判据任一命中即是。"""
    return bool(reply_guard_reason(env))


def _http_url(v) -> str:
    """只有 http(s) 才算回信地址；空/垃圾值一律当「没有」，不猜、不顶替。"""
    s = str(v or "").strip()
    return s if s.startswith(("http://", "https://")) else ""


def validate_message(body: dict) -> tuple[dict | None, tuple[int, dict] | None]:
    """返回 (envelope_fields, error)；两者恰有一个非 None。"""
    # 1) msg_id
    if "msg_id" not in body:
        return None, (400, {"ok": False, "code": "missing_msg_id"})
    v = body["msg_id"]
    if not isinstance(v, str):
        return None, (400, {"ok": False, "code": "missing_msg_id"})
    v = v.strip()
    if not v:
        return None, (400, {"ok": False, "code": "missing_msg_id"})
    if len(v) > 128 or any(c in BAD_MSG_ID_CHARS for c in v):
        return None, (400, {"ok": False, "code": "bad_msg_id"})
    msg_id = v
    # 2) text
    if "text" not in body:
        return None, (400, {"ok": False, "code": "empty_text"})
    t = body["text"]
    if not isinstance(t, str) or not t.strip():
        return None, (400, {"ok": False, "code": "empty_text"})
    # 3) 其余（未知字段容忍，白名单透传）
    #
    # FIX#1：白名单必须包含 in_reply_to / subject / source。
    #   * 上游把 in_reply_to 丢了，于是 Worker._process 里"回信不再触发回信"的守卫
    #     `env.get("in_reply_to")` 永远为空 —— 守卫是死代码，两端会无限乒乓
    #     （实测见 Cindy 侧 mailboxd.stderr.log 里 #r1#r1#r1… 疯长）。
    #   * subject/source 是宿主无关的信封语义，适配器要用；丢了等于每次投递都掉信息。
    fields = {"msg_id": msg_id, "text": t}
    # issue #14：origin / via / reason 也是信封语义的一部分，之前被白名单丢掉，
    # 导致「门铃里 origun=-」「skipped 的 reason 收不到」这类失真。
    for k in ("reply_to", "from", "ts", "in_reply_to", "subject", "source", "status", "thread",
              "origin", "via", "reason"):
        if k in body:
            v = body[k]
            if isinstance(v, str):
                fields[k] = v
            elif k != "ts":
                fields[k] = ""

    # 3b) final / seq（issue #14）：类型必须保留。
    #
    # 之前它们在白名单外，收信端径自丢掉 —— 于是 replies.jsonl 的镜像里 final/seq 永远为空，
    # 消费方分不清心跳与终态，只能去猜 status 的语义。这一整轮改造的目标就是「别让人去猜」。
    #
    # * `final` 只接受布尔（字符串 "true"/"false" 容忍一下，别做别的字符串化 ——
    #   否则消费方还得判 `"True"`/`"true"` 两套）。
    # * `seq` 接受非负整数（现在用 0/1/2，但别把上限写死，将来可能加档）。
    if "final" in body:
        v = body["final"]
        if isinstance(v, bool):
            fields["final"] = v
        elif isinstance(v, str) and v.strip().lower() in ("true", "false"):
            fields["final"] = v.strip().lower() == "true"
        else:
            return None, (400, {"ok": False, "code": "bad_final"})
    if "seq" in body:
        v = body["seq"]
        if isinstance(v, str) and v.strip().isdigit():
            # 数字字符串容忍一次：shell/curl 拼 JSON 时很容易把 "0" 当字符串发过来，
            # 这不影响语义（"0" 就是 0），没必要为它拒掉整封信。
            v = int(v.strip())
        if isinstance(v, bool) or not isinstance(v, int) or v < 0:
            return None, (400, {"ok": False, "code": "bad_seq"})
        fields["seq"] = v

    # 4) thread（issue #10）：可选，但一旦给了就必须是合法标识符。
    #    与 msg_id 同规则（长度 + 禁用字符），避免它被当成路径或日志注入的载体。
    th = str(fields.get("thread") or "").strip()
    if th:
        if len(th) > 128 or any(c in BAD_MSG_ID_CHARS for c in th):
            return None, (400, {"ok": False, "code": "bad_thread"})
        fields["thread"] = th
    else:
        fields.pop("thread", None)
    return fields, None


# ---------------------------------------------------------------------------
# 适配器：独立线程执行 + 超时掐断（不阻塞 worker 心跳）
# ---------------------------------------------------------------------------
class AdapterRunner:
    def __init__(self, spec: str, timeout_s: float):
        mod_name, _, func_name = spec.partition(":")
        if not func_name:
            func_name = "handle"
        # 必须用 import_module：__import__("pkg.mod") 返回的是顶层包 pkg，取不到 pkg.mod 的属性
        import importlib
        mod = importlib.import_module(mod_name)
        self.fn = getattr(mod, func_name)
        self.timeout_s = timeout_s
        self.pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="adapter")

    def run(self, envelope: dict) -> tuple[str, str, str]:
        fut = self.pool.submit(self.fn, envelope)
        try:
            status, text, reason = fut.result(timeout=self.timeout_s)
        except TimeoutError:
            fut.cancel()
            log.error("adapter timeout after %.0fs", self.timeout_s)
            # FIX#6：线程杀不掉。max_workers=1 时一个卡死的适配器会把后面所有来信
            # 永久堵在队列里。换一个新池，把僵尸线程丢在后面自生自灭（它回来也没人收）。
            self._replace_pool()
            return ("failed", f"adapter timed out after {int(self.timeout_s)}s", "adapter_timeout")
        except Exception as e:
            log.exception("adapter raised")
            return ("failed", f"adapter error: {e}", "adapter_error")
        if not (isinstance(status, str) and isinstance(text, str) and isinstance(reason, str)):
            return ("failed", "adapter returned malformed tuple", "adapter_error")
        # issue #11：适配器可以返回四个终态。accepted = 已交付本机 agent、尚无回答；
        # skipped = agent 主动决定不处理。两者都必须带一句人话，但不需要给 reason（skipped 例外，见下）。
        if status not in ADAPTER_FINAL_STATUSES:
            return ("failed", f"adapter returned unknown status {status!r}", "adapter_error")
        if status in ("replied", "accepted"):
            reason = ""                       # 这两个不带 reason
        if status == "skipped" and not reason:
            reason = "skipped_without_reason"  # 跳过必须给理由（issue #11）
        if status == "failed" and not reason:
            reason = "adapter_error"
        return (status, text, reason)

    def _replace_pool(self) -> None:
        old = self.pool
        self.pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="adapter")
        old.shutdown(wait=False, cancel_futures=True)

    def shutdown(self) -> None:
        self.pool.shutdown(wait=False, cancel_futures=True)


# ---------------------------------------------------------------------------
# 回信发送（connect 5s / read 10s，重试 1 次；reply-pending 保证 at-least-once）
# ---------------------------------------------------------------------------
def auto_msg_id(source: str = "mailbox") -> str:
    """按协议推荐格式生成 msg_id：`<source>-<base36(unix_ms)>-<8hex>`，全小写。

    给 `bin/mailbox` 用（issue #17）—— CLI 不该自己再发明一套 id 规则。
    服务端不校验格式，只校验长度与禁用字符，所以这里只需保证唯一 + 可读。
    """
    def b36(n: int) -> str:
        digits = "0123456789abcdefghijklmnopqrstuvwxyz"
        out = ""
        while n:
            n, r = divmod(n, 36)
            out = digits[r] + out
        return out or "0"

    src = "".join(c if (c.isascii() and (c.isalnum() or c in "._-")) else "_"
                  for c in str(source or "mailbox"))[:32] or "mailbox"
    return f"{src.lower()}-{b36(int(time.time() * 1000))}-{uuid.uuid4().hex[:8]}"


def send_reply(url: str, envelope: dict, timeout_connect: float, timeout_read: float) -> tuple[bool, str]:
    data = json.dumps(envelope, ensure_ascii=False).encode("utf-8")
    last_err = ""
    for attempt in range(1 + REPLY_SEND_RETRIES):
        if attempt:
            time.sleep(1.0)
        try:
            req = Request(url, data=data, headers={"Content-Type": "application/json"}, method="POST")
            with urlopen(req, timeout=timeout_read) as resp:
                resp.read()
                return True, ""
        except HTTPError as e:
            last_err = f"HTTP {e.code} from {url}"
            log.warning("reply attempt %d: %s", attempt + 1, last_err)
        except (URLError, socket.timeout, TimeoutError, OSError) as e:
            last_err = f"{type(e).__name__}: {e}"
            log.warning("reply attempt %d: %s", attempt + 1, last_err)
    return False, last_err


# ---------------------------------------------------------------------------
# Worker：单常驻线程串行处理 + 心跳调度
# ---------------------------------------------------------------------------
class Worker(threading.Thread):
    """单 worker：认领 -> 心跳(seq1) -> 适配器 -> final 回信 -> 心跳节拍调度。"""

    def __init__(self, store: Store, runner: AdapterRunner, cfg: dict, sent_keys: set[str], sent_lock: threading.Lock):
        super().__init__(name="worker", daemon=True)
        self.store = store
        self.runner = runner
        self.cfg = cfg
        self.sent_keys = sent_keys
        self.sent_lock = sent_lock
        self.last_beat = 0.0                    # 供 /health 判 worker_alive
        self._stop_evt = threading.Event()   # 不能叫 _stop：会遮蔽 Thread._stop()
        self._wakeup = threading.Event()
        self._current: tuple[str, dict] | None = None   # (inflight_path, envelope)
        self._current_started = 0.0
        self._timer: threading.Timer | None = None

    # -- 生命周期 -------------------------------------------------------------
    def stop(self) -> None:
        self._stop_evt.set()
        self._wakeup.set()

    def run(self) -> None:
        log.info("worker started")
        _last_sweep = 0.0
        while not self._stop_evt.is_set():
            self.last_beat = time.monotonic()
            # issue #11：定期扫一遍「受理了但迟迟没人取件」的信。
            # 放在 worker 节拍里而不是 /health 里 —— GET 不该有副作用。
            if time.monotonic() - _last_sweep >= self.cfg["worker_beat_s"]:
                _last_sweep = time.monotonic()
                try:
                    self._sweep_accepted()
                except Exception:
                    log.exception("sweep_accepted failed")
            item = self.store.claim()
            if item is None:
                # 队列空：按 worker_beat_s 醒来刷新心跳
                self._wakeup.wait(timeout=self.cfg["worker_beat_s"])
                self._wakeup.clear()
                continue
            self._process(item)

    # -- 处理一条 -------------------------------------------------------------
    def _process(self, item: tuple[str, dict]) -> None:
        inflight_path, env = item
        msg_id = env.get("msg_id") or ""
        self._current = item
        self._current_started = time.monotonic()
        # L1 铁律：**回信不能再触发回信**。三条判据任一命中就只入账、不交给 agent、
        # 不产生终态 —— 漏一条就是无限乒乓（2026-12-02 Cindy↔小八 实测几百条）。
        #   1) in_reply_to 非空
        #   2) msg_id 含 `#r`（回信 id 形态 <原 id>#r<seq>）
        #   3) status 是回信方才会带的那几种
        # 为什么三条都要：实测三种形态都出现过。上游还漏了第 1 条能不能用 ——
        # 它把 in_reply_to 从白名单里丢了（见 validate_message 的 FIX#1），
        # 于是判据 1 永远是空的，全靠 2/3 兜着。
        #
        # 但「不处理」不等于「看不见」：只进 processed/ 等于把答案藏起来，任何
        # client adapter 都读不到。所以先把回信镜像到 replies.jsonl 再 finish。
        guard = reply_guard_reason(env)
        if guard:
            log.info("recorded reply (no re-processing) msg_id=%s in_reply_to=%s status=%s",
                     msg_id, env.get("in_reply_to"), env.get("status") or "-")
            if guard == "status":
                # issue #6：这条判据单独命中时，来信可能只是一封**误带 status 的普通正文信**——
                # 它不会交给 adapter、不会产生终态，发信方永远等不到结果，而日志里一切正常。
                # 不在这里改语义（判据 3 是实测里真实存在过的回信形态，砍了会重开回音壁），
                # 只让它不再静默：看到这行就去核一下来信是不是该被处理。
                log.warning("reply guard matched ONLY on status msg_id=%s status=%s "
                            "from=%s — 普通正文信误带 status 时会被静默吞掉，见 issue #6",
                            msg_id, env.get("status"), env.get("from") or "-")
            self.store.append_reply(env)
            self.store.finish(inflight_path)
            self._current = None
            self.last_beat = time.monotonic()
            return
        ticker_stop = None
        try:
            # FIX#4：心跳不能"一认领就发"。上游在 _process 开头发完 seq=1 就再也没动过，
            # 同时 adapter_timeout_s(300) 远大于 WORKER_STALE_S(120) —— 一个长任务跑过
            # 两分钟，/health 就会谎报 worker_alive=false（运维面撒谎）。这里改成：
            # 独立的节拍线程持续刷 last_beat，处理超过 heartbeat_s 才补发一次 seq=1。
            ticker_stop = self._start_ticker(msg_id, env)
            try:
                status, text, reason = self.runner.run(env)
            finally:
                ticker_stop.set()
            # issue #11：适配器只允许返回 4 个终态。老适配器只认识 replied/failed，
            # 新适配器多出 accepted（已交给 agent、尚无回答）与 skipped（主动跳过）。
            # 未知值一律降级成 failed —— 宁可报错，也不能让一个不认识的状态被对端当答案。
            st = str(status or "").strip().lower()
            if st not in ADAPTER_FINAL_STATUSES:
                log.warning("adapter returned unknown status %r for %s, treated as failed", status, msg_id)
                st, text, reason = "failed", (text or ""), (reason or "adapter_bad_status")
            # skipped 必须给理由（issue #11 硬约束 3）：没有理由的「跳过」等于沉默。
            if st == "skipped" and not str(reason or "").strip():
                reason = "skipped_without_reason"
            self._send_final(msg_id, env, st, text, reason)
        except Exception:
            log.exception("process failed for %s", msg_id)
            try:
                self._send_final(msg_id, env, "failed", "internal error while processing", "adapter_error")
            except Exception:
                log.exception("final fallback also failed for %s", msg_id)
        finally:
            self.store.finish(inflight_path)
            self._current = None
            self.last_beat = time.monotonic()

    # -- 心跳节拍（处理期间也持续“活着”）----------------------------------------
    def _start_ticker(self, msg_id: str, env: dict) -> threading.Event:
        """处理期间：每 worker_beat_s 刷一次 last_beat；超过 heartbeat_s 补一条 seq=1。

        契约里 seq 只有 0(排队)/1(处理中)/2(终态) 三档，(msg_id, seq) 又是单次去重，
        所以处理期的心跳**有且只有一条** —— 别想着"每 60s 循环发"，那是旧实现的
        旧实现的去重口径，和这套核心的去重键冲突。
        """
        stop = threading.Event()
        beat_s = max(1.0, float(self.cfg["worker_beat_s"]))
        hb_after = max(1.0, float(self.cfg["heartbeat_s"]))

        def tick() -> None:
            started = time.monotonic()
            hb_sent = False
            while not stop.wait(beat_s):
                self.last_beat = time.monotonic()
                if not hb_sent and time.monotonic() - started >= hb_after:
                    hb_sent = True
                    try:
                        self._send_heartbeat(msg_id, env, HEARTBEAT_SEQ_RUNNING, "正在处理")
                    except Exception:
                        log.exception("heartbeat failed for %s", msg_id)

        t = threading.Thread(target=tick, name="worker-beat", daemon=True)
        t.start()
        return stop

    def _sweep_accepted(self) -> None:
        """超 TTL 仍未被取件的 accepted → 写 escalations.jsonl（每封一次）。

        **只留痕、不推送**：怎么通知到人是各端自己的事（system 适配器 / LaunchAgent / timer），
        core 不认识任何通知方式 —— 这是分层底线。
        """
        raw = self.cfg.get("accepted_ttl_s")
        ttl = ACCEPTED_TTL_S if raw is None else float(raw)
        now = int(time.time())
        for rec in self.store.iter_accepted():
            if rec.get("escalated_at"):
                continue
            age = now - int(rec.get("accepted_ts") or 0)
            if age > ttl:
                if self.store.escalate(rec, ttl):
                    log.error("accepted but unread for %ds (ttl=%ds) msg_id=%s — 已记 escalations.jsonl",
                              age, int(ttl), rec.get("msg_id"))

    def queued_heartbeat(self, msg_id: str, env: dict) -> None:
        """已 ack、还没被认领时也要出声（seq=0，只发一次）。

        FIX#5：上游 Handler 用 threading.Timer 调这个方法，但 Worker 上根本不存在 ——
        每收一封信就抛一个 AttributeError，排队心跳从来没发出去过。
        """
        try:
            # 铁律在排队期同样生效：回信一律不出声。这条是 2026-12-02 21:20 实测漏出来的——
            # 链式信在 spool 里等了 90s（worker 正忙），seq=0 排队心跳绕过了 _process 的守卫，
            # 直接往死地址投了两次。守卫必须覆盖「任何会发信封出去的地方」，不只是处理入口。
            if is_reply_envelope(env):
                log.info("recorded reply (queue, no heartbeat) msg_id=%s", msg_id)
                return
            spool_path = os.path.join(self.store.spool, self.store.safe_name(msg_id) + ".json")
            if not os.path.exists(spool_path):
                return                                  # 已被认领/处理完，交给处理期心跳
            if self.sent_lock.acquire(blocking=False):
                try:
                    if f"{msg_id}#r{HEARTBEAT_SEQ_QUEUED}" in self.sent_keys:
                        return
                finally:
                    self.sent_lock.release()
            self._send_heartbeat(msg_id, env, HEARTBEAT_SEQ_QUEUED, "已收到并落盘，正在排队（前面还有任务）")
        except Exception:
            log.exception("queued heartbeat failed for %s", msg_id)

    # -- 回信 -------------------------------------------------------------------
    def _deliver(self, msg_id: str, envelope: dict, dest_url: str = "") -> None:
        """发送前写 reply-pending 标记，成功后删除；失败写 undelivered。

        FIX#7（致命）：目的地址必须是**来信方**给的 reply_to，不是回信信封里的
        reply_to。上游两处都用了 envelope["reply_to"]，而那个字段被写成了自己的
        reply_base —— 结果每一条回信都寄回自己家：对端永远收不到终态（协议里最硬
        的那条「每条来信必有终态」直接失效），自己的 /msg 还会被自家回信淹没。
        一致性用例只验 ack，所以 13/13 全绿也发现不了。
        """
        # 目的地址**只**认调用方传进来的 dest_url（= 来信信封的 reply_to）。
        # 绝不能回落到 envelope["reply_to"] —— 那是回信信封自己的地址（本端 reply_base），
        # 一回落就是「回信寄给自己」，而且没有地址的来信也会被送进自家队列（23:12 实测）。
        url = (dest_url or "").strip()
        if not url:
            # 「从来没有回信地址」≠「回信投不出去」。前者不进 undelivered —— 否则
            # 每封没带 reply_to 的来信都会在 /health 上堆一条假深度，运维面又开始撒谎。
            log.info("no reply_to, terminal kept locally msg_id=%s status=%s",
                     msg_id, envelope.get("status"))
            return
        # at-least-once 只对**终态**有意义：心跳重投没有任何价值，还可能在重启时
        # 往死地址再投一遍、再落一条 undelivered（2026-12-02 21:23 实测）。
        if envelope.get("final"):
            # 目的地址一起存进标记，否则重启补偿又会按信封里的 reply_to 寄回自己（FIX#7 第二处）
            self.store.mark_reply_pending(msg_id, {**envelope, "_dest": url})
        ok, err = send_reply(url, envelope, REPLY_SEND_CONNECT_S, REPLY_SEND_READ_S)
        if ok:
            self.store.clear_reply_pending(msg_id)
            log.info("reply delivered %s -> %s", msg_id, url)
        else:
            self.store.save_undelivered(msg_id, envelope, err)
            log.error("reply undeliverable %s: %s", msg_id, err)

    def _send_heartbeat(self, msg_id: str, env: dict, seq: int, text: str) -> None:
        self._send_reply_envelope(msg_id, env, seq, final=False, status="still_working", text=text)

    def _send_final(self, msg_id: str, env: dict, status: str, text: str, reason: str) -> None:
        payload = {"status": status, "final": True, "seq": FINAL_SEQ, "text": text}
        # failed 与 skipped 都必须给人一个理由（issue #11 硬约束 2/3）
        if status in ("failed", "skipped"):
            payload["reason"] = reason or ("adapter_error" if status == "failed" else "skipped_without_reason")
        # issue #11：accepted 是「已交付、尚无回答」，本地必须留一枚标记，
        # 否则「受理后没人读」这件事在运维面完全不可见（pending 会是 0，看着很健康）。
        if status == "accepted":
            self.store.mark_accepted(msg_id, env)
        self._send_reply_envelope(msg_id, env, FINAL_SEQ, final=True, status=status, text=text, reason=reason)

    def _send_reply_envelope(self, orig_msg_id: str, env: dict, seq: int, *, final: bool,
                             status: str, text: str, reason: str = "") -> None:
        key = f"{orig_msg_id}#r{seq}"
        with self.sent_lock:
            if key in self.sent_keys:
                return
            self.sent_keys.add(key)
        envelope = {
            "msg_id": key,
            "in_reply_to": orig_msg_id,
            # issue #10 规则 3：回信必须带 thread，且与被回的消息一致。
            # 它是收信端选会话的唯一依据，缺了就等于让对端每封信开新会话。
            "thread": str(env.get("thread") or orig_msg_id),
            "from": self.cfg["self_name"],
            "reply_to": self.cfg["reply_base"],
            "status": status,
            "seq": seq,
            "final": final,
            "text": text,
            # issue #14：回信也带上来源链 —— 「谁最初说的」（origin）和「经过谁」（via）。
            # 与「消息可以转发、授权不能转发」配套：看得到 chain，才谈得上判权。
            "origin": str(env.get("origin") or env.get("from") or ""),
            "via": str(env.get("via") or ""),
        }
        if reason and final:
            envelope["reason"] = reason
        self._deliver(orig_msg_id, envelope, dest_url=str(env.get("reply_to") or ""))

    # -- 启动补偿：上次没发出去的回信重投 -----------------------------------------
    def redeliver_pending(self) -> None:
        for p in self.store.iter_reply_pending():
            base = os.path.basename(p)[: -len(".reply-pending")]
            orig_msg_id = None
            payload = None
            try:
                with open(p, "r", encoding="utf-8") as f:
                    meta = json.load(f)
                orig_msg_id = meta.get("msg_id")
                # FIX#3：回信本体就在标记里，不用去 processed 里找一个从没写过的字段
                payload = meta.get("payload")
            except Exception:
                log.exception("bad reply-pending marker %s", p)
                continue
            if not (orig_msg_id and isinstance(payload, dict) and payload.get("reply_to")):
                # 无法重建（老格式）：直接进 undelivered，别丢
                self.store.save_undelivered(orig_msg_id or base, {"msg_id": orig_msg_id or base}, "reply-pending without rebuildable payload")
                self.store.clear_reply_pending(orig_msg_id or base)
                continue
            # 兜底（Cindy 建议）：链式 id 的「待发回信」根本不该存在——原始来信自己就是
            # 一封回信。重投它只会每次重启都撞一次死地址、再落一条 undelivered 把计数搞脏。
            # 心跳同理（final=False 没有重投价值）。命中就直接清标记。
            if "#r" in str(payload.get("in_reply_to") or "") or not payload.get("final"):
                log.info("drop stale reply-pending %s (chained=%s final=%s)",
                         orig_msg_id, "#r" in str(payload.get("in_reply_to") or ""),
                         payload.get("final"))
                self.store.clear_reply_pending(orig_msg_id)
                continue
            dest = str(payload.get("_dest") or payload.get("reply_to") or "")
            ok, err = send_reply(dest, payload, REPLY_SEND_CONNECT_S, REPLY_SEND_READ_S)
            if ok:
                self.store.clear_reply_pending(orig_msg_id)
                log.info("redelivered reply for %s", orig_msg_id)
            else:
                self.store.save_undelivered(orig_msg_id, payload, err)
                self.store.clear_reply_pending(orig_msg_id)
                log.error("redelivery failed for %s: %s", orig_msg_id, err)


# ---------------------------------------------------------------------------
# HTTP 层
# ---------------------------------------------------------------------------
class MailboxServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, addr: tuple[str, int], handler: type, cfg: dict, store: Store,
                 worker: Worker, sent_keys: set[str], sent_lock: threading.Lock):
        super().__init__(addr, handler)
        self.cfg = cfg
        self.store = store
        self.worker = worker
        self.sent_keys = sent_keys
        self.sent_lock = sent_lock
        self.started_at = time.time()


class Handler(BaseHTTPRequestHandler):
    server_version = VERSION
    protocol_version = "HTTP/1.1"

    # -- 响应辅助 -------------------------------------------------------------
    def _json(self, code: int, payload: dict) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, fmt: str, *args) -> None:      # stderr-only
        sys.stderr.write("%s - - [%s] %s\n" % (self.address_string(), self.log_date_time_string(), fmt % args))

    # -- 路由 -----------------------------------------------------------------
    def do_GET(self) -> None:
        path = urlsplit(self.path).path
        if path == "/health":
            self._handle_health()
        else:
            self._json(404, {"ok": False, "code": "not_found"})

    def do_POST(self) -> None:
        path = urlsplit(self.path).path
        if path != "/msg":
            self._json(404, {"ok": False, "code": "not_found"})
            return
        self._handle_msg()

    def do_PUT(self) -> None:
        self._method_not_allowed()

    def do_DELETE(self) -> None:
        self._method_not_allowed()

    def do_PATCH(self) -> None:
        self._method_not_allowed()

    def _method_not_allowed(self) -> None:
        self._json(405, {"ok": False, "code": "method_not_allowed"})

    # -- /health ---------------------------------------------------------------
    def _handle_health(self) -> None:
        srv: MailboxServer = self.server
        worker_alive = (time.monotonic() - srv.worker.last_beat) <= WORKER_STALE_S
        # 受理未取件：超 TTL 的封数 + 最老一封的年龄（都从 accepted/ 目录数出，不用内存计数器）
        # 注意别写 `or`：accepted_ttl_s=0 是合法配置（立即视为超时），用 `or` 会被默认值吃掉
        _ttl = srv.cfg.get("accepted_ttl_s")
        _ttl = ACCEPTED_TTL_S if _ttl is None else float(_ttl)
        _accepted_over, _oldest_accepted = srv.store.count_accepted(_ttl)
        self._json(200, {
            "ok": True,
            "pending": srv.store.count_pending(),        # 磁盘数出
            "undelivered": srv.store.count_undelivered(),  # 磁盘数出
            # issue #11：受理了但迟迟没人取件的封数与最老那封的年龄 —— 从盘上数
            "accepted_unread": _accepted_over,
            "oldest_accepted_age_s": _oldest_accepted,
            "worker_alive": worker_alive,
            "version": VERSION,
            "protocol": PROTOCOL_VERSION,          # 线协议版本，L1 必填（第五个字段）
            "uptime_s": int(time.time() - srv.started_at),
            "self_name": srv.cfg["self_name"],
        })

    # -- /msg -------------------------------------------------------------------
    def _handle_msg(self) -> None:
        srv: MailboxServer = self.server
        t0 = time.monotonic()
        max_body = srv.cfg["max_body_bytes"]

        # 读 body（Content-Length 预检 + 实读兜底 -> 413）
        try:
            length = int(self.headers.get("Content-Length") or "0")
        except ValueError:
            length = 0
        if length > max_body:
            self._json(413, {"ok": False, "code": "payload_too_large"})
            return
        # 按 Content-Length 精确读取。绝不能"读到 max_body 才停"——keep-alive 下
        # 客户端不会补足字节，read() 会一直阻塞到超时（pi 初版就是这个问题）。
        raw = b""
        if length > 0:
            try:
                raw = self.rfile.read(length)
            except Exception:
                self._json(400, {"ok": False, "code": "bad_json"})
                return
            if len(raw) != length:
                self._json(400, {"ok": False, "code": "bad_json"})
                return

        # JSON 必须是对象
        try:
            body = json.loads(raw.decode("utf-8"))
        except Exception:
            self._json(400, {"ok": False, "code": "bad_json"})
            return
        if not isinstance(body, dict):
            self._json(400, {"ok": False, "code": "bad_json"})
            return

        # 固定顺序校验
        fields, err = validate_message(body)
        if err:
            self._json(err[0], err[1])
            return

        # 组信封并落盘（唯一原子闸门）
        msg_id = fields["msg_id"]
        envelope = {
            "msg_id": msg_id,
            "text": fields["text"],
            # FIX#7 配套：没有回信地址就是没有，**不能**拿自己的 reply_base 顶上。
            # 顶上去的后果是"给对端回信"变成"给自己回信"，对端永远等不到终态。
            # FIX#10：reply_to 指向**本端自己**时按「没有回信地址」处理。
            # 给自己回信永远没有意义，但代价很大：每条来信会额外产生 2 条回信
            # （seq:0 心跳 + seq:2 终态）又投回本队列。worker 是单线程串行 dispatch，
            # 一次 14 条用例就会让队列涨到 3 倍、排十几分钟（2026-12-02 23:08 实测 34 条积压）。
            "reply_to": _self_reply_to(fields.get("reply_to"), srv.cfg.get("reply_base", "")),
            "from": fields.get("from") or "external",
            "ts": fields.get("ts") or iso_now(),
            "received_at": iso_now(),
            # FIX#1 配套：这几个字段必须真的进信封，否则透传了也白透传
            "in_reply_to": fields.get("in_reply_to") or "",
            "subject": fields.get("subject") or "",
            "source": fields.get("source") or "",
            "status": fields.get("status") or "",
            # issue #14：来源链与理由必须原样进信封，否则下游（门铃/镜像/运维）
            # 看不到「谁转来的」「为什么跳过」。
            "origin": fields.get("origin") or "",
            "via": fields.get("via") or "",
            "reason": fields.get("reason") or "",
        }
        # final / seq 只在真的给了的时候写，免得给普通来信伪造出「我是终态」的假象
        if "final" in fields:
            envelope["final"] = fields["final"]
        if "seq" in fields:
            envelope["seq"] = fields["seq"]

        # 裸 status 校验（issue #11）：带已知终态/心跳 status，却既没有 in_reply_to、
        # msg_id 也不含 `#r` —— 这是一封「自称是回信、却不知道在回什么」的信。
        # 交给适配器就会被当成普通来信处理，等于给回音壁留了一道后门
        # （2026-12-10 小八在 1.5 老端实测：这种形态三条判据全落空，直接进了 adapter）。
        st = envelope["status"].strip().lower()
        if st and st in STATUS_REQUIRES_REF and not envelope["in_reply_to"] and "#r" not in msg_id:
            log.warning("rejecting bare status without context ref msg_id=%s status=%s from=%s",
                        msg_id, st, envelope["from"])
            self._json(400, {"ok": False, "code": "bad_status_without_ref"})
            return

        # thread（issue #10）：显式 > 继承 > 自身。
        #   * 回信必须继承父信的 thread（一条链一个 thread）；
        #   * 父信查不到（比如对端刚重启、seen 被清理）就用 in_reply_to 兜底，
        #     宁可链头认错也不能留空 —— 空 thread 会让适配器每封信都开新会话。
        explicit_thread = str(fields.get("thread") or "")
        derived_thread = ""
        if envelope["in_reply_to"]:
            derived_thread = srv.store.lookup_thread(envelope["in_reply_to"]) or envelope["in_reply_to"]
        thread = explicit_thread or derived_thread or msg_id
        if explicit_thread and derived_thread and explicit_thread != derived_thread:
            log.warning("thread mismatch msg_id=%s explicit=%s derived=%s — 显式值优先（issue #10 Q2）",
                        msg_id, explicit_thread, derived_thread)
        envelope["thread"] = thread
        # 有人回答某条「已受理」的信 → 标记可以清了（它不再是"悬着没下文"的）
        if envelope["in_reply_to"]:
            srv.store.clear_accepted(envelope["in_reply_to"])

        try:
            is_new = srv.store.store_envelope(envelope)
        except Exception:
            log.exception("store_envelope failed for %s", msg_id)
            self._json(500, {"ok": False, "code": "internal_error"})
            return

        # 同 msg_id 但内容不同 = 真正的撞号（小玛 2026-12-10 探针里踩到的坑：
        # accepted 占掉一个 seq 后，真答案若复用同一个 msg_id，会被 ack=duplicate
        # 静默吞掉，replies.jsonl 里只剩 accepted 那行）。
        # 重投同样的内容是正常重试，安静返回 duplicate；内容变了就必须喊出来。
        conflict = False
        if not is_new:
            prev = srv.store.load_seen(msg_id)
            if prev and (str(prev.get("text") or "") != envelope["text"]
                         or str(prev.get("status") or "") != envelope["status"]):
                conflict = True
                log.warning("duplicate msg_id with DIFFERENT content msg_id=%s "
                            "(kept the first one; new payload saved under undelivered/)", msg_id)
                try:
                    srv.store.save_undelivered(msg_id, envelope, "duplicate_msg_id_conflict")
                except Exception:
                    log.exception("save_undelivered failed for conflict %s", msg_id)

        elapsed = int((time.monotonic() - t0) * 1000)
        ack = "stored" if is_new else "duplicate"
        self._json(200, {
            "ok": True,
            "ack": ack,
            "delivered": True,
            "duplicate": not is_new,
            "msg_id": msg_id,
            "state": "queued",
            "elapsedMs": elapsed,
            **({"conflict": True} if conflict else {}),
        })
        if is_new:
            srv.worker._wakeup.set()          # 立刻唤醒 worker 认领

        # 排队心跳（seq 0）：已 ack 未认领，每 heartbeat_s 一次（后台发，不占回执）
        # FIX#8：Timer 不吃 daemon 关键字（它的 __init__ 只有 interval/function/args/kwargs），
        # 上游这一行每收一封信就抛 TypeError —— 排队心跳从来没跑起来过，还污染日志。
        # 只有「新信 + 不是回信」才需要排队心跳：重复投递本来就已处理过，
        # 回信按铁律一个字都不该发出去。
        if is_new and not is_reply_envelope(envelope):
            t = threading.Timer(float(srv.cfg["heartbeat_s"]), srv.worker.queued_heartbeat,
                                args=(msg_id, envelope))
            t.daemon = True
            t.start()


# ---------------------------------------------------------------------------
# 启动
# ---------------------------------------------------------------------------
def build_and_start(cfg: dict) -> MailboxServer:
    store = Store(cfg["data_dir"])
    requeued = store.release_all_inflight()
    if requeued:
        log.info("requeued %d inflight envelope(s)", requeued)

    sent_keys: set[str] = set()
    sent_lock = threading.Lock()
    runner = AdapterRunner(cfg["adapter"], cfg["adapter_timeout_s"])
    worker = Worker(store, runner, cfg, sent_keys, sent_lock)
    worker.start()

    srv = MailboxServer((cfg["bind"], cfg["port"]), Handler, cfg, store, worker, sent_keys, sent_lock)
    return srv


def main(argv: list[str]) -> int:
    logging.basicConfig(
        stream=sys.stderr,                       # L1: 日志只写 stderr
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    # 位置参数或 --config/-c 都接受（pi 初版只认位置参数，运维时会踩）
    argv = [a for a in argv[1:]]
    cfg_path = None
    i = 0
    while i < len(argv):
        a = argv[i]
        if a in ("--config", "-c") and i + 1 < len(argv):
            cfg_path = argv[i + 1]; i += 2
        elif not a.startswith("-") and cfg_path is None:
            cfg_path = a; i += 1
        else:
            i += 1
    cfg = load_config(cfg_path)
    return serve(cfg)


def serve(cfg: dict) -> int:
    """用一份**已解析**的配置启动并阻塞运行。bin/ 的组装点走这里（system 层先定 bind/data_dir）。"""
    log.info("starting %s adapter=%s data_dir=%s bind=%s:%d",
             VERSION, cfg["adapter"], cfg["data_dir"], cfg["bind"], cfg["port"])

    srv = build_and_start(cfg)

    # 启动补偿：重投上次未发出的回信
    srv.worker.redeliver_pending()

    stop = threading.Event()

    def on_term(signum, frame) -> None:
        log.info("received signal %d, shutting down", signum)
        stop.set()

    signal.signal(signal.SIGTERM, on_term)
    signal.signal(signal.SIGINT, on_term)

    server_thread = threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.5},
                                     name="http", daemon=True)
    server_thread.start()

    while not stop.wait(timeout=1.0):
        pass

    srv.worker.stop()
    srv.worker.join(timeout=3)
    srv.worker.runner.shutdown()
    srv.shutdown()
    srv.server_close()
    log.info("bye")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
