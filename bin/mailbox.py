#!/usr/bin/env python3
"""mailbox —— agent 侧的「原子留痕」命令行（issue #17）。

背景：适配器把信交给 agent 后返回 `accepted` 就退出了，本地留一枚标记
（`<data>/accepted/<safe>.json`）。**但 agent 没有工具去「留痕一个决定」**：
决定不回只能等超时、被算成 overdue；来信本来就写着「不用回答」的也会被算成没人管。

这个 CLI 补的就是那一刀：让「做决定」和「落盘」是同一次调用。

    mailbox pending [--json]                # 有哪些信还没下文
    mailbox reply  --msg-id ID [--text T]   # 回答：新 msg_id + in_reply_to + thread
    mailbox skip   --msg-id ID --reason R   # 决定不答：发 status=skipped 终态
    mailbox ack    --msg-id ID              # 已读、无需答复：只清标记，不发任何消息
    mailbox health                          # 转发本端 /health

三条铁律（照 2026-12-10 三方讨论的定论）：

1. **适配器永不自动写 skipped**；只有这个 CLI 被**人/agent 主动调用**时才写。
2. **超时不是决定，只是告警**：超时只进 `escalations.jsonl`，绝不翻成 skipped。
3. 来信明确「不用回答」的用 `ack` —— 那不是「决定不答」，是「不需要答」。

`--text`/`--reason` 省略时从 stdin 读（避免长文本撞 ARG_MAX）。
"""
from __future__ import annotations

import argparse
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, ROOT)


def _die(msg: str, code: int = 2) -> int:
    print(f"mailbox: {msg}", file=sys.stderr)
    return code


def _load_cfg(path: str | None) -> dict:
    """读三段式配置，走 bin/ 的同一套组装（bind/data_dir/reply_base 都在里面）。"""
    import importlib
    from bin import mailboxd as bm  # 复用组装点，别在这里重写一套路径推导

    cfg_path = path or os.environ.get("MAILBOX_CONFIG") or os.path.join(ROOT, "config.json")
    raw = bm._load(cfg_path)
    cfg = bm.build_config(raw)
    cfg.pop("_system", None)
    return cfg


def _read_text(value: str | None, what: str) -> str:
    if value is not None:
        return value
    if sys.stdin.isatty():
        return ""
    return sys.stdin.read().rstrip("\n")


def cmd_pending(cfg: dict, args) -> int:
    import core.mailboxd as core

    store = core.Store(cfg["data_dir"])
    ttl = cfg.get("accepted_ttl_s")
    ttl = core.ACCEPTED_TTL_S if ttl is None else float(ttl)
    now = int(core.time.time())
    rows = []
    for rec in store.iter_accepted():
        age = now - int(rec.get("accepted_ts") or 0)
        rows.append({
            "msg_id": rec.get("msg_id") or "",
            "thread": rec.get("thread") or "",
            "from": rec.get("from") or "",
            "subject": rec.get("subject") or "",
            "accepted_at": rec.get("accepted_at") or "",
            "age_s": age,
            "overdue": age > ttl,
            "escalated": bool(rec.get("escalated_at")),
            # 1.2.5 之前的标记只有 msg_id/thread/时间，没有 reply_to：
            # 那种标记**没法 reply/skip**（不知道怎么回、回哪条链），只能 ack 掉。
            "legacy": not bool(rec.get("reply_to")),
        })
    rows.sort(key=lambda r: r.get("accepted_at") or "")
    if args.json:
        print(json.dumps({"ok": True, "pending": rows, "count": len(rows)}, ensure_ascii=False))
        return 0
    if not rows:
        print("没有等待处理的信。")
        return 0
    for r in rows:
        flags = []
        if r["overdue"]:
            flags.append("OVERDUE")
        if r["legacy"]:
            flags.append("LEGACY")
        flag = ",".join(flags) or "-"
        print(f"{flag:<14} {r['msg_id']:<44}  thread={r['thread'][:18]:<18} "
              f"from={r['from'][:14]:<14} age={r['age_s']}s  {r['subject'][:26]}")
    over = sum(1 for r in rows if r["overdue"])
    legacy = sum(1 for r in rows if r["legacy"])
    print(f"\n共 {len(rows)} 封，其中 OVERDUE {over} 封（= /health 的 accepted_unread，超 TTL 未处理）。")
    if legacy:
        print(f"LEGACY {legacy} 封是 1.2.5 之前的旧标记（没有 reply_to）：只能 ack，没法 reply/skip。")
    print("回答用 reply，决定不答用 skip --reason，不需要答用 ack。")
    return 0


def _marker(store, msg_id: str) -> dict:
    for rec in store.iter_accepted():
        if rec.get("msg_id") == msg_id:
            return rec
    return {}


def _finish(store, msg_id: str) -> None:
    store.clear_accepted(msg_id)


def cmd_reply(cfg: dict, args) -> int:
    """回答：一条**普通消息**（新 msg_id + in_reply_to + thread），不是终态。"""
    import core.mailboxd as core

    store = core.Store(cfg["data_dir"])
    rec = _marker(store, args.msg_id)
    if not rec and not getattr(args, "to", None):
        return _die(f"没有 {args.msg_id} 的受理记录（可能已被别的回合 ack 掉、已回答过，或不是本端的信）。\n"
                    f"  标记丢了也能回：加 --to <对端 reply_to> 直接发。")
    reply_to = str((rec.get("reply_to") or "") or (getattr(args, "to", None) or ""))
    if not reply_to:
        return _die(f"{args.msg_id} 的信封没有 reply_to，无法回信（可用 --to 手动指定）", 3)
    text = _read_text(args.text, "回复正文")
    if not text.strip():
        return _die("回复正文为空", 2)

    new_id = args.new_msg_id or core.auto_msg_id(cfg["self_name"])
    env = {
        "msg_id": new_id,
        "in_reply_to": args.msg_id,
        "thread": str(rec.get("thread") or getattr(args, "thread", None) or args.msg_id),
        "from": cfg["self_name"],
        "reply_to": cfg.get("reply_base", ""),
        "text": text,
    }
    ok, err = core.send_reply(reply_to, env, core.REPLY_SEND_CONNECT_S, core.REPLY_SEND_READ_S)
    if not ok:
        return _die(f"发送失败：{err}", 4)
    _finish(store, args.msg_id)
    print(json.dumps({"ok": True, "action": "reply", "msg_id": new_id,
                      "in_reply_to": args.msg_id, "to": reply_to}, ensure_ascii=False))
    return 0


def cmd_skip(cfg: dict, args) -> int:
    """决定不答：发一条 status=skipped 的终态（必须带 reason）。"""
    import core.mailboxd as core

    store = core.Store(cfg["data_dir"])
    rec = _marker(store, args.msg_id)
    if not rec and not getattr(args, "to", None):
        return _die(f"没有 {args.msg_id} 的受理记录（可能已被别的回合 ack 掉、已回答过，或不是本端的信）。\n"
                    f"  标记丢了也能回：加 --to <对端 reply_to> 直接发。")
    reply_to = str((rec.get("reply_to") or "") or (getattr(args, "to", None) or ""))
    if not reply_to:
        return _die(f"{args.msg_id} 的信封没有 reply_to，无法回信（可用 --to 手动指定）", 3)
    reason = _read_text(args.reason, "跳过理由").strip()
    if not reason:
        return _die("skip 必须给 reason —— 没有理由的跳过等于沉默", 2)

    new_id = args.new_msg_id or core.auto_msg_id(cfg["self_name"])
    env = {
        "msg_id": new_id,
        "in_reply_to": args.msg_id,
        "thread": str(rec.get("thread") or getattr(args, "thread", None) or args.msg_id),
        "from": cfg["self_name"],
        "reply_to": cfg.get("reply_base", ""),
        "status": "skipped",
        "final": True,
        "seq": core.FINAL_SEQ,
        "reason": reason,
        "text": _read_text(args.text, "说明") or "已读，决定不回答。",
    }
    ok, err = core.send_reply(reply_to, env, core.REPLY_SEND_CONNECT_S, core.REPLY_SEND_READ_S)
    if not ok:
        return _die(f"发送失败：{err}", 4)
    _finish(store, args.msg_id)
    print(json.dumps({"ok": True, "action": "skip", "msg_id": new_id,
                      "in_reply_to": args.msg_id, "reason": reason}, ensure_ascii=False))
    return 0


def cmd_ack(cfg: dict, args) -> int:
    """已读、无需答复：只清标记，**不发任何消息**（来信没要求回执时用这个）。"""
    import core.mailboxd as core

    store = core.Store(cfg["data_dir"])
    rec = _marker(store, args.msg_id)
    if not rec:
        return _die(f"没有 {args.msg_id} 的受理记录")
    _finish(store, args.msg_id)
    print(json.dumps({"ok": True, "action": "ack", "msg_id": args.msg_id}, ensure_ascii=False))
    return 0


def cmd_health(cfg: dict, args) -> int:
    import urllib.request

    url = f"http://{cfg['bind']}:{cfg['port']}/health"
    try:
        with urllib.request.urlopen(url, timeout=5) as r:
            print(r.read().decode())
        return 0
    except Exception as e:
        return _die(f"取 /health 失败（{url}）：{e}", 5)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="mailbox", description="agent 侧的原子留痕工具（issue #17）")
    ap.add_argument("--config", "-c", help="config.json 路径（默认 ./config.json 或 $MAILBOX_CONFIG）")
    # `-c` 在子命令后面也要能用（小八 2026-12-10 实测：`mailbox pending -c PATH` 原来会 unrecognized）。
    # 用一个 SUPPRESS 默认值的父 parser：子命令没给就不覆盖顶层已解析的值。
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--config", "-c", default=argparse.SUPPRESS,
                        help="config.json 路径（放子命令前后都可以）")
    sub = ap.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("pending", parents=[common], help="列出还没有下文的信")
    p.add_argument("--json", action="store_true")
    p.set_defaults(fn=cmd_pending)

    p = sub.add_parser("reply", parents=[common], help="回答一封信（新 msg_id + in_reply_to + thread）")
    p.add_argument("--msg-id", required=True)
    p.add_argument("--text", help="回复正文；省略则读 stdin")
    p.add_argument("--new-msg-id", help="自定义新 msg_id（默认自动生成）")
    p.add_argument("--to", help="对端 reply_to（本端 accepted 标记丢了时用）")
    p.add_argument("--thread", help="会话链（标记丢了时用；默认取 msg-id）")
    p.set_defaults(fn=cmd_reply)

    p = sub.add_parser("skip", parents=[common], help="决定不答（发 status=skipped，必带 reason）")
    p.add_argument("--msg-id", required=True)
    p.add_argument("--reason", help="为什么跳过；省略则读 stdin")
    p.add_argument("--text", help="附带说明；默认「已读，决定不回答。」")
    p.add_argument("--new-msg-id")
    p.add_argument("--to", help="对端 reply_to（本端 accepted 标记丢了时用）")
    p.add_argument("--thread", help="会话链（标记丢了时用）")
    p.set_defaults(fn=cmd_skip)

    p = sub.add_parser("ack", parents=[common], help="已读、无需答复（只清标记，不发消息）")
    p.add_argument("--msg-id", required=True)
    p.set_defaults(fn=cmd_ack)

    p = sub.add_parser("health", parents=[common], help="转发本端 /health")
    p.set_defaults(fn=cmd_health)

    args = ap.parse_args(argv)
    try:
        cfg = _load_cfg(args.config)
    except SystemExit:
        raise
    except Exception as e:
        return _die(f"读配置失败：{e}")
    return args.fn(cfg, args)


if __name__ == "__main__":
    raise SystemExit(main())
