#!/usr/bin/env python3
"""信箱一致性测试：同一套用例打三个实现，输出逐项对照。

用法: python3 mailbox_conformance.py <name>=<url> [<name>=<url> ...]
例:   MAILBOX_PEERS="a=http://host-a:8769/msg,b=http://host-b:8769/msg" \
       python3 tests/conformance.py
       # 或显式： python3 tests/conformance.py a=http://host-a:8769/msg

只测"线协议"（wire），不测各家的 agent 适配层。
每条用例独立记录：PASS / FAIL / 差异细节。
"""
from __future__ import annotations

import json
import os
import sys
import time
import urllib.error
import urllib.request

TIMEOUT = 15
EXPECTED_PROTOCOL = "1.5"     # L1 线协议版本；对端不一致就说明字段契约不是同一版
# 回信投递地址（可选）：设成你自己能观察到的信箱，便于看对端回信。
# 留空 = 请求里不带 reply_to，对端不会回信（只测投递侧）。
REPLY_TO = os.environ.get("MAILBOX_REPLY_TO", "")


def post(url: str, body: dict, timeout: float = TIMEOUT) -> tuple[int, dict, float, str]:
    data = json.dumps(body, ensure_ascii=False).encode()
    req = urllib.request.Request(url, data=data,
                                headers={"Content-Type": "application/json"}, method="POST")
    t0 = time.time()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read().decode("utf-8", "ignore")
            code = r.status
    except urllib.error.HTTPError as e:
        raw = e.read().decode("utf-8", "ignore")
        code = e.code
    except Exception as e:  # noqa: BLE001
        return 0, {}, int((time.time() - t0) * 1000), repr(e)
    elapsed = int((time.time() - t0) * 1000)
    try:
        return code, json.loads(raw) if raw else {}, elapsed, ""
    except json.JSONDecodeError:
        return code, {}, elapsed, raw[:120]


def get_json(url: str, timeout: float = 10) -> tuple[int, dict]:
    try:
        with urllib.request.urlopen(url, timeout=timeout) as r:
            return r.status, json.loads(r.read().decode("utf-8", "ignore") or "{}")
    except Exception as e:  # noqa: BLE001
        return 0, {"_error": repr(e)}


def run(name: str, url: str) -> dict:
    # 唯一性要求：只用秒级时间戳时，连续两次运行可能落在同一秒 → 第二次的 msg_id 早已存在
    # → 全部判 duplicate（stored=0），看起来像"服务端幂等坏了"。必须是秒 + pid + 随机。
    stamp = f"{int(time.time())}-{os.getpid()}-{os.urandom(2).hex()}"
    mid = f"conf-{name}-{stamp}"
    out: dict = {"name": name, "url": url, "checks": {}}

    # C1 首次投递：200 + ack=stored + delivered=true + msg_id 回显 + 时延
    code, body, ms, err = post(url, {"msg_id": mid, "text": "一致性测试，请忽略。",
                                     "from": "conformance", "origin": "Cindy",
                                     "reply_to": REPLY_TO, "subject": "conformance"})
    out["checks"]["C1 首次投递"] = {
        "code": code, "ack": body.get("ack"), "delivered": body.get("delivered"),
        "msg_id_echo": body.get("msg_id") == mid, "ms": ms, "err": err,
        "pass": code == 200 and body.get("ack") == "stored" and body.get("delivered") is True,
    }

    # C2 幂等：同 msg_id、**完全相同的内容**再投 → 200 + ack=duplicate（不是错误码）
    #
    # 内容必须与 C1 一字不差：1.2.3 起「同 msg_id 但内容不同」会被判为撞号（conflict/Duplicate），
    # 那是另一种故障，不属于幂等用例。重试的语义就是"同一封信又到了一次"。
    code, body, ms, err = post(url, {"msg_id": mid, "text": "一致性测试，请忽略。",
                                     "from": "conformance", "origin": "Cindy",
                                     "reply_to": REPLY_TO, "subject": "conformance"})
    out["checks"]["C2b 重试不得误报撞号"] = {
        "code": code, "conflict": body.get("conflict"),
        "pass": code == 200 and not body.get("conflict"),
    }
    out["checks"]["C2 幂等 duplicate"] = {
        "code": code, "ack": body.get("ack"), "duplicate": body.get("duplicate"),
        "ms": ms, "pass": code == 200 and body.get("ack") == "duplicate",
    }

    # C3 空正文：必须结构化拒收（4xx），不能 500、不能挂住
    code, body, ms, err = post(url, {"msg_id": mid + "-empty", "text": "", "from": "conformance"})
    out["checks"]["C3 空正文拒收"] = {
        "code": code, "body_keys": sorted(body.keys())[:4], "ms": ms,
        "pass": 400 <= code < 500,
    }

    # C4 未知字段：必须容忍（前向兼容），不能 500
    code, body, ms, err = post(url, {"msg_id": mid + "-extra", "text": "未知字段测试",
                                     "from": "conformance", "x_unknown": {"a": 1},
                                     "status": "queued", "seq": "0", "final": False,
                                     **({"reply_to": REPLY_TO} if REPLY_TO else {})})
    out["checks"]["C4 未知字段容忍"] = {
        "code": code, "ack": body.get("ack"), "ms": ms,
        "pass": code == 200 and body.get("ack") in ("stored", "duplicate"),
    }

    # C5 回执时延：<=200ms（投递即完成的核心承诺）
    out["checks"]["C5 回执时延"] = {
        "ms": out["checks"]["C1 首次投递"]["ms"],
        "pass": out["checks"]["C1 首次投递"]["ms"] <= 200,
    }

    # C5b 并发幂等：8 路并发同 msg_id，必须恰好 1 个 stored，其余 duplicate
    import concurrent.futures
    cmid = f"conf-conc-{name}-{stamp}"
    def _one(_i):
        c, b, _ms, _e = post(url, {"msg_id": cmid, "text": "并发幂等测试",
                                   "from": "conformance", **({"reply_to": REPLY_TO} if REPLY_TO else {})})
        return c, b.get("ack")
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
        results = list(ex.map(_one, range(8)))
    stored = sum(1 for c, a in results if a == "stored")
    dup = sum(1 for c, a in results if a == "duplicate")
    out["checks"]["C5b 并发幂等(8路)"] = {
        "stored": stored, "duplicate": dup, "codes": sorted({c for c, _ in results}),
        "pass": stored == 1 and dup == 7,
    }

    # C8 msg_id 必填：缺失 → 4xx（v1.5 起不再 auto 生成）
    code, body, ms, err = post(url, {"text": "没有 msg_id 的信", "from": "conformance"})
    out["checks"]["C8 缺 msg_id 拒收"] = {
        "code": code, "app_code": body.get("code"), "ms": ms,
        "pass": 400 <= code < 500,
    }

    # C9 msg_id 含路径分隔符 → 4xx（防路径穿越）
    code, body, ms, err = post(url, {"msg_id": f"conf/{name}/{stamp}", "text": "x", "from": "conformance"})
    out["checks"]["C9 非法 msg_id 拒收"] = {
        "code": code, "app_code": body.get("code"), "pass": 400 <= code < 500,
    }

    # C10 msg_id 超长（129 字符）→ 4xx
    code, body, ms, err = post(url, {"msg_id": "x" * 129, "text": "x", "from": "conformance"})
    out["checks"]["C10 超长 msg_id 拒收"] = {
        "code": code, "pass": 400 <= code < 500,
    }

    # C11 校验顺序：既缺 msg_id 又空 text → 必须报 missing_msg_id（信封优先）
    code, body, ms, err = post(url, {"text": "", "from": "conformance"})
    out["checks"]["C11 校验顺序(msg_id优先)"] = {
        "code": code, "app_code": body.get("code"),
        "pass": 400 <= code < 500 and body.get("code") == "missing_msg_id",
    }

    # C12 msg_id 含 0x7F → 400 bad_msg_id
    code, body, ms, err = post(url, {"msg_id": f"conf-del-{stamp}\u007f", "text": "x"})
    out["checks"]["C12 0x7F 拒收"] = {
        "code": code, "app_code": body.get("code"), "pass": 400 <= code < 500,
    }

    # C6 /health：200 + ok=true
    from urllib.parse import urlsplit
    parts = urlsplit(url)
    health_url = f"{parts.scheme}://{parts.netloc}/health"
    code, body = get_json(health_url)
    required = ["ok", "pending", "undelivered", "worker_alive", "protocol"]
    missing = [k for k in required if k not in body]
    out["checks"]["C6 /health"] = {
        "code": code, "ok": body.get("ok"), "missing": missing,
        "pass": code == 200 and body.get("ok") is True and not missing,
    }
    proto = body.get("protocol")
    if not proto:
        import re as _re
        m = _re.search(r"\+p(\d+\.\d+)", str(body.get("version") or ""))
        proto = m.group(1) if m else None
    out["protocol"] = proto

    # C7 信封回显能力：C1 的 ack 里是否带回 msg_id（决定发起方能否对账）
    out["checks"]["C7 msg_id 回显"] = {"pass": out["checks"]["C1 首次投递"]["msg_id_echo"]}

    out["passed"] = sum(1 for c in out["checks"].values() if c["pass"])
    out["total"] = len(out["checks"])
    return out


def _env_peers() -> list[tuple[str, str]]:
    """从环境变量读对端：MAILBOX_PEERS="alma=http://a/msg,cindy=http://b/msg" """
    raw = os.environ.get("MAILBOX_PEERS", "").strip()
    if not raw:
        return []
    out = []
    for item in raw.split(","):
        if "=" in item:
            n, u = item.split("=", 1)
            out.append((n.strip(), u.strip()))
    return out


DEFAULT_PEERS = _env_peers()


def main(argv: list[str]) -> int:
    if not argv:                      # 无参数 = 回归三端（就是那条"改完必跑"的命令）
        argv = [f"{n}={u}" for n, u in DEFAULT_PEERS]
    targets = []
    for a in argv:
        if "=" not in a:
            print(f"跳过（格式应为 name=url）: {a}")
            continue
        n, u = a.split("=", 1)
        targets.append((n, u))

    results = [run(n, u) for n, u in targets]

    for r in results:
        print(f"\n=== {r['name']}  {r['url']}   {r['passed']}/{r['total']}")
        for k, v in r["checks"].items():
            mark = "✅" if v["pass"] else "❌"
            detail = {kk: vv for kk, vv in v.items() if kk != "pass"}
            print(f"  {mark} {k}: {json.dumps(detail, ensure_ascii=False)}")

    # C13 协议版本一致：所有对端必须报同一个协议版本，且等于 EXPECTED_PROTOCOL
    protos = {r["name"]: r.get("protocol") for r in results}
    ok = all(v == EXPECTED_PROTOCOL for v in protos.values())
    for r in results:
        r["checks"]["C13 协议版本一致"] = {
            "reported": r.get("protocol"), "expected": EXPECTED_PROTOCOL, "pass": ok,
        }
    if not ok:
        print(f"\n[协议版本] 期望 {EXPECTED_PROTOCOL}，实测 {protos}")

    # 差异矩阵
    keys = list(results[0]["checks"].keys()) if results else []
    print("\n=== 一致性矩阵（✅=通过）")
    head = "用例".ljust(20) + "".join(r["name"].ljust(10) for r in results)
    print(head)
    for k in keys:
        row = k.ljust(20)
        for r in results:
            row += ("✅" if r["checks"].get(k, {}).get("pass") else "❌").ljust(10)
        print(row)
    print("\n=== 逐项差异明细")
    for k in keys:
        vals = {r["name"]: {kk: vv for kk, vv in r["checks"].get(k, {}).items() if kk != "pass"}
                for r in results}
        uniq = {json.dumps(v, ensure_ascii=False, sort_keys=True) for v in vals.values()}
        if len(uniq) > 1:
            print(f"  ⚠ {k}")
            for n, v in vals.items():
                print(f"      {n}: {json.dumps(v, ensure_ascii=False)}")
    return 0 if all(r["passed"] == r["total"] for r in results) else 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
