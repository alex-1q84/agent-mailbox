"""System adapters: 只负责"怎么在这台机器上跑"。core 不得 import 本包。"""
from typing import Protocol


class SystemAdapter(Protocol):
    name: str

    def bind_address(self, want: str) -> str:
        """want 为具体 IP 时原样返回；为 "auto" 时自行探测（tailscale0 / 本机非环回）。"""

    def resolve_data_dir(self, want: str) -> str:
        """want 为空时给 OS 约定默认值；否则原样（支持 ~ 展开）。"""

    def notify(self, title: str, body: str) -> None:
        """可选通知，must be best-effort：任何异常都必须吞掉。"""

    def service_template(self, cfg: dict) -> str:
        """返回可直接落盘的 launchd plist / systemd unit 文本。"""
