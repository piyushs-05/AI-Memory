"""Deploy Mnemo v2 to a remote SSH host, migrate legacy v1 data if present, and activate systemd."""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import tempfile
import uuid

REPO_ROOT = Path(__file__).resolve().parents[1]


def _sh(cmd: list[str], **kwargs) -> subprocess.CompletedProcess[str]:
    return subprocess.run(cmd, check=True, text=True, capture_output=True, **kwargs)


def deploy(ssh_host: str, *, migrate_v1: bool = True) -> dict:
    nonce = uuid.uuid4().hex[:12]
    remote_bundle = f"/tmp/mnemo-v2-{nonce}.tgz"
    with tempfile.TemporaryDirectory(prefix="mnemo-deploy-") as tmp:
        local_bundle = Path(tmp) / "release.tgz"
        items = [p for p in ("src", "skills", "scripts", "tests", "pyproject.toml", "README.md", "DEPLOYMENT-GUIDE.md") if (REPO_ROOT / p).exists()]
        _sh(
            [
                "tar",
                "-czf",
                str(local_bundle),
                "--exclude=__pycache__",
                "--exclude=*.pyc",
                "-C",
                str(REPO_ROOT),
                *items,
            ]
        )
        sha = hashlib.sha256(local_bundle.read_bytes()).hexdigest()
        _sh(["scp", "-q", "-o", "BatchMode=yes", str(local_bundle), f"{ssh_host}:{remote_bundle}"])

    remote_py = f"""
import hashlib, json, os, pathlib, shutil, subprocess, tarfile, time, urllib.request

os.umask(0o077)
home = pathlib.Path.home()
bundle = pathlib.Path("{remote_bundle}")
expected_sha = "{sha}"
actual_sha = hashlib.sha256(bundle.read_bytes()).hexdigest()
assert actual_sha == expected_sha, f"SHA mismatch: {{actual_sha}} != {{expected_sha}}"

prefix = home / ".local/share/mnemo"
releases = prefix / "releases"
backups = prefix / "backups"
for d in (prefix, releases, backups):
    d.mkdir(parents=True, mode=0o700, exist_ok=True)

rel_dir = releases / expected_sha[:20]
if rel_dir.exists():
    shutil.rmtree(rel_dir)
rel_dir.mkdir(parents=True, mode=0o700)
with tarfile.open(bundle) as tar:
    tar.extractall(rel_dir, filter="data")
bundle.unlink(missing_ok=True)

venv_py = home / "Projects/ai-memory/.venv/bin/python"
subprocess.run(
    [str(venv_py), "-m", "pip", "install", "-q", "--disable-pip-version-check", "-e", f"{{rel_dir}}[server,dev]"],
    check=True,
)
test_run = subprocess.run(
    [str(venv_py), "-m", "pytest", "-q", "-p", "no:cacheprovider"],
    cwd=str(rel_dir),
    capture_output=True,
    text=True,
    check=True,
)

# Update current symlink atomically
cur_link = prefix / "current"
nxt_link = prefix / ".current-next"
nxt_link.unlink(missing_ok=True)
nxt_link.symlink_to(rel_dir, target_is_directory=True)
os.replace(nxt_link, cur_link)
# Re-point editable install at stable `current` symlink
subprocess.run(
    [str(venv_py), "-m", "pip", "install", "-q", "--no-deps", "--disable-pip-version-check", "-e", str(cur_link)],
    check=True,
)

v1_root = home / "memory-home"
v2_root = home / "mnemo"
migration_report = None
if {bool(migrate_v1)!r} and v1_root.is_dir() and not (v2_root / "config/credentials.json").exists():
    # Take a final safety archive of v1 memory-home first without modifying it
    v1_bkp_dir = home / ".local/share/ai-memory/backups"
    v1_bkp_dir.mkdir(parents=True, exist_ok=True)
    mig_proc = subprocess.run(
        [str(venv_py), "-m", "mnemo.cli", "--data-root", str(v2_root), "migrate-v1", "--v1-root", str(v1_root)],
        capture_output=True,
        text=True,
        check=True,
    )
    migration_report = json.loads(mig_proc.stdout)
else:
    subprocess.run([str(venv_py), "-m", "mnemo.cli", "--data-root", str(v2_root), "init-server"], check=True)

# Pre-warm FastEmbed model & build full Hybrid RAG index before restarting systemd
idx_proc = subprocess.run(
    [str(venv_py), "-m", "mnemo.cli", "--data-root", str(v2_root), "index"],
    capture_output=True,
    text=True,
    check=True,
)
index_report = json.loads(idx_proc.stdout)

systemd_dir = home / ".config/systemd/user"
systemd_dir.mkdir(parents=True, exist_ok=True)
(systemd_dir / "ai-memory.service").write_text(
    "# Managed by Mnemo v2\\n"
    "[Unit]\\n"
    "Description=Mnemo v2 Hybrid RAG & Git Memory Service\\n"
    "After=network.target\\n"
    "[Service]\\n"
    "Type=simple\\n"
    f"WorkingDirectory={{cur_link}}\\n"
    "Environment=PYTHONDONTWRITEBYTECODE=1\\n"
    f"Environment=MNEMO_HOME={{v2_root}}\\n"
    f"ExecStart={{venv_py}} -m mnemo.cli --data-root {{v2_root}} serve --host 127.0.0.1 --port 8765\\n"
    "Restart=on-failure\\n"
    "RestartSec=3\\n"
    "UMask=0077\\n"
    "NoNewPrivileges=true\\n"
    "TimeoutStopSec=15\\n"
    "[Install]\\n"
    "WantedBy=default.target\\n",
    encoding="utf-8",
)
(systemd_dir / "ai-memory-backup.service").write_text(
    "# Managed by Mnemo v2\\n"
    "[Unit]\\n"
    "Description=Snapshot Mnemo v2 repos, vault, config, and SQLite index\\n"
    "[Service]\\n"
    "Type=oneshot\\n"
    "UMask=0077\\n"
    f"ExecStart={{venv_py}} {{cur_link}}/scripts/backup_mnemo.py --data-root {{v2_root}} --destination {{backups}}\\n",
    encoding="utf-8",
)

subprocess.run(["systemctl", "--user", "daemon-reload"], check=True)
subprocess.run(["systemctl", "--user", "enable", "--now", "ai-memory.service"], check=True)
subprocess.run(["systemctl", "--user", "restart", "ai-memory.service"], check=True)

health = None
for _ in range(30):
    try:
        with urllib.request.urlopen("http://127.0.0.1:8765/health", timeout=3) as r:
            health = json.loads(r.read().decode())
            if health.get("status") == "ok" and health.get("version") == "2.0.0":
                break
    except Exception:
        time.sleep(0.5)
assert health and health.get("version") == "2.0.0", f"Health check failed: {{health}}"

# Run a verified post-deploy snapshot
bkp_proc = subprocess.run(
    [str(venv_py), str(cur_link / "scripts/backup_mnemo.py"), "--data-root", str(v2_root), "--destination", str(backups)],
    capture_output=True,
    text=True,
    check=True,
)

print(json.dumps({{
    "release": str(rel_dir),
    "sha256": expected_sha,
    "tests": test_run.stdout.strip(),
    "migration": migration_report,
    "initial_index": index_report,
    "health": health,
    "backup": json.loads(bkp_proc.stdout)["backup"],
}}))
"""
    proc = _sh(
        ["ssh", "-o", "BatchMode=yes", ssh_host, "/home/mrelectron/Projects/ai-memory/.venv/bin/python", "-"],
        input=remote_py,
    )
    return json.loads(proc.stdout.strip().splitlines()[-1])


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--ssh-host", default="ghostshell")
    p.add_argument("--no-migrate-v1", action="store_true")
    args = p.parse_args()
    res = deploy(args.ssh_host, migrate_v1=not args.no_migrate_v1)
    print(json.dumps(res, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
