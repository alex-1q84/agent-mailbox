#!/usr/bin/env python3
"""组装点：读三段式配置 → 实例化 system adapter → 载入 client adapter → 交给 core 运行。

依赖方向固定：bin → core / system / client；core 不 import 另外两层。
"""
from __future__ import annotations

import importlib
import json
import os
import sys
import logging

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, ROOT)

CORE_KEYS = ("bind", "port", "self_name", "reply_base", "max_body_bytes",
             "heartbeat_s", "worker_beat_s", "adapter_timeout_s", "accepted_ttl_s")


def _load(path: str) -> dict:
    with open(os.path.expanduser(path), "r", encoding="utf-8") as f:
        raw = json.load(f)
    if not isinstance(raw, dict) or "core" not in raw:
        raise SystemExit("config 必须是三段式对象：{\"core\":{…},\"system\":{…},\"client\":{…}}")
    return raw


def build_config(raw: dict) -> dict:
    core = dict(raw.get("core") or {})
    sysc = dict(raw.get("system") or {})
    cli = dict(raw.get("client") or {})

    sys_name = sysc.get("adapter") or ("system.macos_launchd" if sys.platform == "darwin"
                                       else "system.linux_systemd")
    system = importlib.import_module(sys_name)

    cfg = {k: core[k] for k in CORE_KEYS if k in core}
    cfg.setdefault("port", 8769)
    cfg.setdefault("self_name", "mailbox")
    cfg.setdefault("max_body_bytes", 262144)
    cfg.setdefault("heartbeat_s", 60)
    cfg.setdefault("worker_beat_s", 15)
    cfg.setdefault("adapter_timeout_s", 300)

    cfg["bind"] = system.bind_address(str(core.get("bind") or "auto"))
    cfg["data_dir"] = system.resolve_data_dir(str(sysc.get("data_dir") or ""))
    cfg["reply_base"] = core.get("reply_base") or f"http://{cfg['bind']}:{cfg['port']}/msg"

    adapter = cli.get("adapter") or "client.noop"
    if ":" not in adapter:
        adapter += ":handle"
    cfg["adapter"] = adapter

    # client adapter 的 options 通过环境变量传给适配器（适配器只依赖 env，不依赖 core）
    # 唯一约定：options 的每个键 → MAILBOX_OPT_<KEY大写>；另把 core 的适配器超时也一并注入
    for k, v in (cli.get("options") or {}).items():
        os.environ[f"MAILBOX_OPT_{k.upper()}"] = str(v)
    os.environ["MAILBOX_OPT_ADAPTER_TIMEOUT_S"] = str(cfg["adapter_timeout_s"])

    cfg["_system"] = system            # 供可观测/通知使用（core 只按鸭子类型用 notify）
    return cfg


def main(argv: list[str]) -> int:
    cfg_path = None
    args = argv[1:]
    i = 0
    while i < len(args):
        a = args[i]
        if a in ("--config", "-c") and i + 1 < len(args):
            cfg_path = args[i + 1]; i += 2
        elif not a.startswith("-") and cfg_path is None:
            cfg_path = a; i += 1
        else:
            i += 1
    cfg_path = os.environ.get("MAILBOX_CONFIG") or cfg_path or os.path.join(ROOT, "config.json")

    logging.basicConfig(stream=sys.stderr, level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(name)s %(message)s")
    cfg = build_config(_load(cfg_path))
    system = cfg.pop("_system", None)
    logging.getLogger("mailboxd").info("wired: system=%s client=%s bind=%s:%s",
                                       getattr(system, "name", "?"), cfg["adapter"],
                                       cfg["bind"], cfg["port"])

    import core.mailboxd as core
    return core.serve(cfg)


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
