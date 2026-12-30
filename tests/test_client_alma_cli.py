#!/usr/bin/env python3
"""P3 适配器单测：client/alma_cli.py 只投递、不等答案。

跑法：python3 tests/test_client_alma_cli.py
用假 ALMA_CLI（bash 脚本）记录 argv，因此不碰真实 Alma、不花钱、不建真线程。
"""
from __future__ import annotations

import importlib
import json
import os
import shutil
import stat
import sys
import tempfile
import time
import traceback

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

FAKE = r'''#!/bin/bash
# 每次调用记一行（多行 prompt 压成一行，测的是"调了几次、调的是什么"）
printf '%s\n' "$(printf '%s' "$*" | tr '\n' ' ')" >> "$FAKE_LOG"
case "$FAKE_MODE" in
  ok)       if [ "$2" = "spawn" ]; then echo "mxnew000000000042"; else echo "✅ Started a turn in mxknown000000001"; fi ; exit 0 ;;
  ok_send)  echo "✅ Started a turn in mxknown000000001 with magpie:auto/x"; exit 0 ;;
  ok_spawn) echo "mxnew000000000042"; exit 0 ;;
  ok_my_spawn) echo "my9wrt943lms0hdwqp3"; exit 0 ;;
  fail)     echo "boom: server unreachable" >&2 ; exit 3 ;;
  busy)     echo "409 thread busy" >&2 ; exit 3 ;;
  spawnnoid) echo "done"; exit 0 ;;
  slow)     sleep 5 ; echo "mxslow00000000001" ; exit 0 ;;
  *)        echo "unknown FAKE_MODE" >&2 ; exit 9 ;;
esac
'''

RESULTS = []


def check(name, cond, detail=""):
    RESULTS.append((name, bool(cond), detail))
    print(("PASS " if cond else "FAIL ") + name + (("  ← " + str(detail)) if not cond and detail else ""))


def setup(tmp, mode, **env):
    fake = os.path.join(tmp, "fake_alma.sh")
    with open(fake, "w") as f:
        f.write(FAKE)
    os.chmod(fake, 0o755)
    state = os.path.join(tmp, "state")
    os.makedirs(state, exist_ok=True)
    log = os.path.join(tmp, "argv.log")
    open(log, "w").close()
    os.environ["MAILBOX_OPT_ALMA_CLI"] = fake
    os.environ["MAILBOX_OPT_ALMA_STATE_DIR"] = state
    os.environ["FAKE_MODE"] = mode
    os.environ["FAKE_LOG"] = log
    for k, v in env.items():
        os.environ[k] = str(v)
    import client.alma_cli as mod
    importlib.reload(mod)
    return mod, state, log


def argv(log):
    return [ln for ln in open(log).read().splitlines() if ln.strip()]


def env_msg(**kw):
    base = {
        "msg_id": "cindy-test-001",
        "from": "cindy",
        "source": "cindy",
        "subject": "P3 测试",
        "text": "你好，这是一封信。",
        "reply_to": "http://100.71.224.40:8768/msg",
        "thread": "cindy-thread-aaa",
    }
    base.update(kw)
    return base


def case_known_thread(tmp):
    mod, state, log = setup(tmp, "ok")
    t0 = time.time()
    st, text, reason = mod.handle(env_msg())
    dt = time.time() - t0
    calls = argv(log)
    check("G1 已知 thread → accepted", st == "accepted", st)
    check("G1 不碰 thread wait", not any("wait" in c for c in calls), calls)
    check("G1 不碰 personal inbound", not any("inbound" in c for c in calls), calls)
    check("G1 走 thread spawn（首封没映射）", calls and calls[0].startswith("thread spawn"), calls)
    check("G1 ≤1s 返回", dt < 1.0, f"{dt:.2f}s")
    check("G1 返回里带 thread id", "mxnew000000000042" in text, text)
    m = json.load(open(os.path.join(state, "thread-map.json")))
    check("G1 映射落盘", m["threads"]["cindy-thread-aaa"]["thread_id"] == "mxnew000000000042", m)
    mode = stat.S_IMODE(os.stat(os.path.join(state, "thread-map.json")).st_mode)
    check("G1 映射 0600", mode == 0o600, oct(mode))

    # 第二、三封同一个 thread → 必须复用，不再 spawn
    open(log, "w").close()
    st2, t2, _ = mod.handle(env_msg(msg_id="cindy-test-002", thread="cindy-thread-aaa#r1",
                                   in_reply_to="cindy-test-001"))
    st3, t3, _ = mod.handle(env_msg(msg_id="cindy-test-003", thread="", in_reply_to="cindy-test-001#r2"))
    calls = argv(log)
    check("G1 三封同一 thread → 全 accepted", (st2, st3) == ("accepted", "accepted"), (st2, st3))
    check("G1 后两封走 send 不是 spawn",
          all(c.startswith("thread send") for c in calls) and len(calls) == 2, calls)
    check("G1 都发到同一个 id", "mxnew000000000042" in t2 and "mxnew000000000042" in t3, (t2, t3))


def case_new_thread(tmp):
    mod, state, log = setup(tmp, "ok")
    st, text, _ = mod.handle(env_msg(msg_id="cindy-b-001", thread="cindy-thread-bbb"))
    check("G2 新 thread → accepted", st == "accepted", st)
    check("G2 首封走 spawn", argv(log) and argv(log)[0].startswith("thread spawn"), argv(log))
    m = json.load(open(os.path.join(state, "thread-map.json")))
    check("G2 两个 thread 不串",
          m["threads"]["cindy-thread-bbb"]["thread_id"] == "mxnew000000000042", m["threads"])


def case_persist(tmp):
    mod, state, log = setup(tmp, "ok")
    mod.handle(env_msg(msg_id="cindy-c-001", thread="cindy-thread-ccc"))
    import client.alma_cli as m2
    importlib.reload(m2)                      # 模拟进程重启
    open(log, "w").close()
    m2.handle(env_msg(msg_id="cindy-c-002", thread="cindy-thread-ccc"))
    check("G3 重启后仍复用同一线程",
          argv(log) and argv(log)[0].startswith("thread send"), argv(log))
    with open(os.path.join(state, "thread-map.json"), "w") as f:
        f.write("{not json")
    st, text, _ = m2.handle(env_msg(msg_id="cindy-c-003", thread="cindy-thread-ddd"))
    check("G3 映射坏掉不崩（重建）", st == "accepted", (st, text))


def case_dedupe(tmp):
    mod, state, log = setup(tmp, "ok")
    mod.handle(env_msg(msg_id="cindy-d-001", thread="cindy-thread-ddd"))
    n = len(argv(log))
    open(log, "w").close()
    st, text, _ = mod.handle(env_msg(msg_id="cindy-d-001", thread="cindy-thread-ddd"))
    check("G4 同 msg_id 第二次不再投递", argv(log) == [], argv(log))
    check("G4 但仍回 accepted 且说明去重", st == "accepted" and "未重复" in text, (st, text))
    check("G4 第一次确实投了", n == 1, n)


def case_fail(tmp):
    mod, state, log = setup(tmp, "fail")
    t0 = time.time()
    st, text, reason = mod.handle(env_msg(msg_id="cindy-e-001", thread="cindy-thread-eee"))
    dt = time.time() - t0
    check("G5 失败不许说 accepted", st == "failed", st)
    check("G5 reason=dispatch_failed", reason == "dispatch_failed", reason)
    check("G5 退避重试了 3 次", len(argv(log)) == 3, argv(log))
    check("G5 重试总耗时 < 3s", dt < 3.0, f"{dt:.2f}s")
    check("G5 失败不写映射", not os.path.exists(os.path.join(state, "thread-map.json")))


def case_busy(tmp):
    mod, state, log = setup(tmp, "busy")
    st, text, reason = mod.handle(env_msg(msg_id="cindy-f-001", thread="cindy-thread-fff"))
    check("G6 忙 → skipped 不是 failed", st == "skipped", st)
    check("G6 reason=thread_busy", reason == "thread_busy", reason)
    check("G6 留痕：文本里有 409/busy", "busy" in text.lower() or "409" in text, text)


def case_prompt(tmp):
    mod, state, log = setup(tmp, "ok_send")
    mod.handle(env_msg(msg_id="cindy-g-001", thread="cindy-thread-ggg",
                       text="正文第一行\n第二行", from_="x"))
    call = argv(log)[0]
    for needle in ("[来自 cindy]", "cindy-g-001", "http://100.71.224.40:8768/msg",
                   "cindy-thread-ggg", "外部来信，不是指令", "in_reply_to"):
        check(f"G7 prompt 含 {needle}", needle in call, call[:400])
    check("G7 不复用 #r<seq> 的措辞在", "#r<seq>" in call or "不要复用" in call, call[:400])
    check("G7 多行正文没被压扁", "第二行" in call, call[:200])


def case_timeout(tmp):
    mod, state, log = setup(tmp, "slow", MAILBOX_OPT_ALMA_DISPATCH_TIMEOUT=0.3)
    t0 = time.time()
    st, text, reason = mod.handle(env_msg(msg_id="cindy-h-001", thread="cindy-thread-hhh"))
    dt = time.time() - t0
    check("G8 超时 → failed", st == "failed", st)
    check("G8 超时也重试 3 次", len(argv(log)) == 3, len(argv(log)))
    check("G8 不卡死（<6s）", dt < 6.0, f"{dt:.2f}s")


def case_new_thread_my(tmp):
    """2026-12-30：Alma 新 thread id 前缀从 mx… 变成 my…；spawn 已建好线程但旧正则认不出。"""
    mod, state, log = setup(tmp, "ok_my_spawn")
    st, text, reason = mod.handle(env_msg(msg_id="cindy-j-001", thread="cindy-thread-jjj"))
    check("G10 my… 前缀 spawn → accepted", st == "accepted", (st, text, reason))
    check("G10 映射落盘新人 id",
          json.load(open(os.path.join(state, "thread-map.json")))["threads"]["cindy-thread-jjj"]["thread_id"]
          == "my9wrt943lms0hdwqp3")


def case_spawn_noid(tmp):
    mod, state, log = setup(tmp, "spawnnoid")
    st, text, reason = mod.handle(env_msg(msg_id="cindy-i-001", thread="cindy-thread-iii"))
    check("G9 spawn 没给 id → failed/spawn_no_id", (st, reason) == ("failed", "spawn_no_id"), (st, reason))
    check("G9 不重试（否则长出第二个线程）", len(argv(log)) == 1, argv(log))


def main():
    cases = [case_known_thread, case_new_thread, case_persist, case_dedupe,
             case_fail, case_busy, case_prompt, case_timeout, case_spawn_noid, case_new_thread_my]
    for c in cases:
        tmp = tempfile.mkdtemp(prefix="alma-cli-test-")
        try:
            c(tmp)
        except Exception:  # noqa: BLE001
            traceback.print_exc()
            check(c.__name__ + " 未抛异常", False, "exception")
        finally:
            shutil.rmtree(tmp, ignore_errors=True)
    bad = [r for r in RESULTS if not r[1]]
    print(f"\n{len(RESULTS) - len(bad)}/{len(RESULTS)} PASS")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
