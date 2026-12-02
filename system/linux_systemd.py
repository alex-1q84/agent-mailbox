"""Linux 系统适配器：systemd --user + notify-send + tailscale CLI。

注意：`systemctl --user` 在非登录 shell 里常缺 XDG_RUNTIME_DIR / DBUS_SESSION_BUS_ADDRESS，
安装脚本必须显式带（或用 `machinectl shell`）。`Linger=yes` 才能在登出后继续跑。
"""
from __future__ import annotations

import ipaddress
import os
import sys
import shutil
import subprocess

name = "linux_systemd"


def bind_address(want: str) -> str:
    want = (want or "").strip()
    if want and want.lower() != "auto":
        return want
    exe = shutil.which("tailscale")
    if exe:
        try:
            out = subprocess.run([exe, "ip", "-4"], capture_output=True, text=True, timeout=8)
            for line in (out.stdout or "").split("\n"):
                token = line.strip()
                if not token or " " in token:
                    continue
                try:
                    addr = ipaddress.ip_address(token)
                except ValueError:
                    continue
                if not addr.is_loopback:
                    return str(addr)
        except (OSError, subprocess.SubprocessError):
            pass
    return "127.0.0.1"


def resolve_data_dir(want: str) -> str:
    want = (want or "").strip()
    if want:
        return os.path.realpath(os.path.abspath(os.path.expanduser(want)))
    base = os.path.expanduser("~/.local/share/agent-mailbox")
    return os.path.realpath(base)


def notify(title: str, body: str) -> None:
    exe = shutil.which("notify-send")
    if not exe:
        return
    try:
        subprocess.run([exe, "-a", "agent-mailbox", str(title or "")[:60], str(body or "")[:120]],
                       capture_output=True, timeout=8)
    except (OSError, subprocess.SubprocessError):
        pass


def service_template(cfg: dict) -> str:
    py = cfg.get("python") or sys.executable    # 由调用方显式给，不读环境变量
    return f"""[Unit]
Description=agent-mailbox ({cfg.get('self_name', 'mailbox')})
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
WorkingDirectory={cfg['workdir']}
ExecStart={py} {cfg['bin']} --config {cfg['config']}
Restart=always
RestartSec=5
Environment=PYTHONUNBUFFERED=1

[Install]
WantedBy=default.target
"""
