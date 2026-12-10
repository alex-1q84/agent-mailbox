"""macOS 系统适配器：launchd + osascript + Tailscale CLI 探测。

踩过的两个坑（务必保留）：
1. 主机名可能含非 ASCII，`HTTPServer.server_bind` 内部的 `socket.getfqdn()` 在 launchd
   无 locale 时会抛 `TypeError: encoding of hostname failed`。
   本仓目前的规避有两条：`bind_address()` 只返回 IP（不返回主机名）+ plist 里写 `LANG=en_US.UTF-8`。
   **注意 core 还没有自实现 `server_bind`** —— 如果哪天要直接 bind 主机名，得先在 core 里补上，
   否则这个异常还会回来。
2. `Tailscale ip -4` 在非 GUI 会话**返回码 0 但 stdout 是错误文本**，必须用 ipaddress 校验。
"""
from __future__ import annotations

import ipaddress
import os
import sys
import subprocess

name = "macos_launchd"

_TS_CANDIDATES = (
    "/Applications/Tailscale.app/Contents/MacOS/Tailscale",
    "/opt/homebrew/bin/tailscale",
    "/usr/local/bin/tailscale",
    "tailscale",
)


def bind_address(want: str) -> str:
    want = (want or "").strip()
    if want and want.lower() != "auto":
        return want
    found: list[str] = []
    for cmd in _TS_CANDIDATES:
        try:
            out = subprocess.run([cmd, "ip", "-4"], capture_output=True, text=True, timeout=8)
        except (OSError, subprocess.SubprocessError):
            continue
        for line in (out.stdout or "").split("\n"):
            token = line.strip()
            if not token or " " in token:
                continue
            try:
                addr = ipaddress.ip_address(token)
            except ValueError:
                continue
            if addr.is_loopback:
                continue
            found.append(str(addr))
    for ip in found:
        if ipaddress.ip_address(ip) in ipaddress.ip_network("100.64.0.0/10"):
            return ip
    return found[0] if found else "127.0.0.1"


def resolve_data_dir(want: str) -> str:
    want = (want or "").strip()
    if want:
        return os.path.realpath(os.path.abspath(os.path.expanduser(want)))
    base = os.path.expanduser("~/Library/Application Support/agent-mailbox")
    return os.path.realpath(base)


def notify(title: str, body: str) -> None:
    try:
        t = (title or "").replace('"', "'")[:60]
        b = (body or "").replace('"', "'")[:120]
        subprocess.run(["osascript", "-e", f'display notification "{b}" with title "📮 {t}"'],
                       capture_output=True, timeout=8)
    except (OSError, subprocess.SubprocessError):
        pass


def service_template(cfg: dict) -> str:
    py = cfg.get("python") or sys.executable    # 由调用方显式给，不读环境变量
    return f"""<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key><string>{cfg.get('label', 'com.example.agent-mailbox')}</string>
  <key>ProgramArguments</key>
  <array>
    <string>{py}</string><string>{cfg['bin']}</string>
    <string>--config</string><string>{cfg['config']}</string>
  </array>
  <key>WorkingDirectory</key><string>{cfg['workdir']}</string>
  <key>RunAtLoad</key><true/>
  <key>KeepAlive</key><true/>
  <key>StandardErrorPath</key><string>{cfg['logdir']}/mailboxd.stderr.log</string>
  <key>StandardOutPath</key><string>{cfg['logdir']}/mailboxd.stdout.log</string>
  <key>EnvironmentVariables</key>
  <dict>
    <key>PATH</key><string>/usr/local/bin:/opt/homebrew/bin:/usr/bin:/bin:/usr/sbin:/sbin</string>
    <key>LANG</key><string>en_US.UTF-8</string>
  </dict>
</dict>
</plist>
"""
