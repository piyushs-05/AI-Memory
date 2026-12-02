"""Per-user Linux systemd user-service installer for Mnemo Sync v2 (Section 11).

Explicitly opt-in: does not enable linger automatically, never modifies MCP configs,
and preserves local queue/config on uninstall.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path

UNIT_NAME = "mnemo-sync-v2.service"


def unit_path() -> Path:
    return Path.home() / ".config" / "systemd" / "user" / UNIT_NAME


def render_unit(python_exe: str, interval: int) -> str:
    return (
        "[Unit]\n"
        "Description=Mnemo Sync v2 per-user background uploader\n"
        "After=network-online.target\n\n"
        "[Service]\n"
        "Type=simple\n"
        f"ExecStart={python_exe} -m ai_memory.client_sync.cli daemon --interval {interval}\n"
        "Restart=on-failure\n"
        "RestartSec=15\n\n"
        "[Install]\n"
        "WantedBy=default.target\n"
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Install/check/uninstall Mnemo Sync v2 systemd user service")
    parser.add_argument("action", choices=["install", "status", "uninstall"])
    parser.add_argument("--python", default=sys.executable)
    parser.add_argument("--interval", type=int, default=300)
    args = parser.parse_args()

    path = unit_path()
    if args.action == "status":
        installed = path.is_file()
        active = False
        if installed:
            proc = subprocess.run(["systemctl", "--user", "is-active", UNIT_NAME], capture_output=True, text=True)
            active = proc.returncode == 0
        print(json.dumps({"installed": installed, "active": active, "unit_path": str(path)}))
        return

    if args.action == "uninstall":
        subprocess.run(["systemctl", "--user", "disable", "--now", UNIT_NAME], check=False, capture_output=True)
        path.unlink(missing_ok=True)
        subprocess.run(["systemctl", "--user", "daemon-reload"], check=False, capture_output=True)
        print(json.dumps({"installed": False, "state_preserved": True}))
        return

    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(render_unit(args.python, args.interval), encoding="utf-8")
    subprocess.run(["systemctl", "--user", "daemon-reload"], check=True)
    subprocess.run(["systemctl", "--user", "enable", "--now", UNIT_NAME], check=True)
    print(json.dumps({"installed": True, "unit_path": str(path), "interval_seconds": args.interval}))


if __name__ == "__main__":
    main()
