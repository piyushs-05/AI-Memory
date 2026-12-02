"""mnemo-sync CLI: enroll, run, daemon, status, pause, resume, resolve, doctor, service (Section 11)."""

from __future__ import annotations

import argparse
import json
import signal
import sys
import threading
import uuid
from pathlib import Path
from typing import Any

from .config import (
    DomainConfig,
    TransportConfig,
    default_state_root,
    load_client_config,
    save_client_config,
    validate_enrollment_root,
)
from .engine import SyncEngine
from .queue import ClientQueue
from .transport import TransportError, build_transport
from .watchers import PollingWatcher


def _print_json(obj: dict[str, Any]) -> None:
    sys.stdout.write(json.dumps(obj, ensure_ascii=False, indent=2) + "\n")


def _cmd_enroll(args: argparse.Namespace, state_root: Path) -> int:
    cfg = load_client_config(state_root)
    existing_roots = [Path(d.root) for d in cfg.domains]
    resolved = validate_enrollment_root(Path(args.root), existing_roots=existing_roots)
    domain_id = args.domain_id or str(uuid.uuid4())

    if args.transport_kind:
        cfg.transport = TransportConfig(
            kind=args.transport_kind,
            host_alias=args.host_alias or cfg.transport.host_alias,
            profile=args.profile or cfg.transport.profile,
            http_url=args.http_url or cfg.transport.http_url,
            token_file=args.token_file or cfg.transport.token_file,
        )

    dom = DomainConfig(
        domain_id=domain_id,
        root=resolved.as_posix(),
        scope_id=args.scope_id,
        project_id=args.project_id,
        auto_sync=not args.no_auto_sync,
    )
    cfg.domains.append(dom)
    save_client_config(cfg, state_root)
    queue = ClientQueue(state_root)
    try:
        queue.upsert_domain(dom)
    finally:
        queue.close()
    _print_json({"ok": True, "device_id": cfg.device_id, "domain": dom.to_dict(), "state_root": str(state_root)})
    return 0


def _cmd_run(args: argparse.Namespace, state_root: Path) -> int:
    cfg = load_client_config(state_root)
    if not cfg.domains:
        _print_json({"ok": False, "error": "No domains enrolled; run 'mnemo-sync enroll' first"})
        return 4
    queue = ClientQueue(state_root)
    transport = build_transport(cfg.transport)
    try:
        engine = SyncEngine(config=cfg, queue=queue, transport=transport)
        result = engine.sync_once(
            domain_ids=[args.domain] if args.domain else None,
            force_rehash=bool(args.force_rehash),
        )
        _print_json(result)
        return int(result.get("exit_code", 0))
    finally:
        transport.close()
        queue.close()


def _cmd_daemon(args: argparse.Namespace, state_root: Path) -> int:
    cfg = load_client_config(state_root)
    queue = ClientQueue(state_root)
    transport = build_transport(cfg.transport)
    stop_event = threading.Event()

    def _on_sig(signum: int, frame: Any) -> None:
        stop_event.set()

    signal.signal(signal.SIGINT, _on_sig)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _on_sig)

    watcher = PollingWatcher(interval_seconds=float(args.interval))
    engine = SyncEngine(config=cfg, queue=queue, transport=transport)
    try:
        while not stop_event.is_set():
            engine.sync_once()
            if not watcher.wait_next(stop_event):
                break
        return 0
    finally:
        transport.close()
        queue.close()


def _cmd_status(args: argparse.Namespace, state_root: Path) -> int:
    cfg = load_client_config(state_root)
    queue = ClientQueue(state_root)
    try:
        summary = queue.status_summary(args.domain)
        domains_status = [
            {
                "domain_id": d.domain_id,
                "scope_id": d.scope_id,
                "enabled": d.enabled,
                "root_available": Path(d.root).is_dir(),
            }
            for d in cfg.domains
            if not args.domain or d.domain_id == args.domain
        ]
        out = {
            "device_id": cfg.device_id,
            "domains": domains_status,
            "queue": summary,
        }
        _print_json(out)
        if summary["blocked_auth"] > 0:
            return 4
        if summary["conflict"] > 0 or summary["rejected"] > 0:
            return 3
        if summary["queued"] + summary["sending"] + summary["outcome_unknown"] + summary["retry_wait"] > 0:
            return 2
        return 0
    finally:
        queue.close()


def _cmd_pause_resume(args: argparse.Namespace, state_root: Path, *, enabled: bool) -> int:
    cfg = load_client_config(state_root)
    updated = False
    new_domains: list[DomainConfig] = []
    for d in cfg.domains:
        if d.domain_id == args.domain:
            new_domains.append(DomainConfig(**{**d.to_dict(), "enabled": enabled}))
            updated = True
        else:
            new_domains.append(d)
    if not updated:
        _print_json({"ok": False, "error": f"Unknown domain_id: {args.domain}"})
        return 4
    cfg.domains = new_domains
    save_client_config(cfg, state_root)
    queue = ClientQueue(state_root)
    try:
        queue.set_domain_enabled(args.domain, enabled)
    finally:
        queue.close()
    _print_json({"ok": True, "domain_id": args.domain, "enabled": enabled})
    return 0


def _cmd_resolve(args: argparse.Namespace, state_root: Path) -> int:
    queue = ClientQueue(state_root)
    try:
        ok = queue.resolve_operation(args.operation, action=args.action)
        _print_json({"ok": ok, "operation_id": args.operation, "action": args.action})
        return 0 if ok else 4
    finally:
        queue.close()


def _cmd_doctor(args: argparse.Namespace, state_root: Path) -> int:
    cfg = load_client_config(state_root)
    checks: dict[str, Any] = {
        "state_root": str(state_root),
        "device_id": cfg.device_id,
        "domains_count": len(cfg.domains),
        "roots_ok": all(Path(d.root).is_dir() for d in cfg.domains),
    }
    transport = build_transport(cfg.transport)
    try:
        hello = transport.hello({})
        checks["server_reachable"] = True
        checks["protocol_version"] = hello.get("protocol_version")
        checks["capabilities"] = hello.get("capabilities")
        _print_json({"ok": True, "checks": checks})
        return 0
    except TransportError as exc:
        checks["server_reachable"] = False
        checks["error_code"] = exc.error_code
        _print_json({"ok": False, "checks": checks})
        return 4 if exc.http_status in (401, 403) else 2
    finally:
        transport.close()


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="mnemo-sync", description="Deterministic Sync v2 upload client")
    parser.add_argument("--state-dir", type=Path, default=None, help="Override local client state directory")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_enroll = sub.add_parser("enroll", help="Register a local domain root for Sync v2")
    p_enroll.add_argument("--root", required=True)
    p_enroll.add_argument("--scope-id", required=True)
    p_enroll.add_argument("--domain-id", default=None)
    p_enroll.add_argument("--project-id", default=None)
    p_enroll.add_argument("--transport-kind", choices=["ssh_bridge", "http_local"], default=None)
    p_enroll.add_argument("--host-alias", default=None)
    p_enroll.add_argument("--profile", default=None)
    p_enroll.add_argument("--http-url", default=None)
    p_enroll.add_argument("--token-file", default=None)
    p_enroll.add_argument("--no-auto-sync", action="store_true")

    p_run = sub.add_parser("run", help="Run upload sync")
    p_run.add_argument("--once", action="store_true", default=True)
    p_run.add_argument("--domain", default=None)
    p_run.add_argument("--force-rehash", action="store_true")

    p_daemon = sub.add_parser("daemon", help="Run background polling sync loop")
    p_daemon.add_argument("--interval", type=float, default=300.0)

    p_status = sub.add_parser("status", help="Show compact sync status")
    p_status.add_argument("--json", action="store_true", default=True)
    p_status.add_argument("--domain", default=None)

    p_pause = sub.add_parser("pause", help="Pause sync for a domain")
    p_pause.add_argument("--domain", required=True)

    p_resume = sub.add_parser("resume", help="Resume sync for a domain")
    p_resume.add_argument("--domain", required=True)

    p_resolve = sub.add_parser("resolve", help="Resolve a conflict/rejected operation")
    p_resolve.add_argument("--operation", required=True)
    p_resolve.add_argument("--action", choices=["drop", "retry"], default="drop")

    sub.add_parser("doctor", help="Check local state and server connectivity")

    args = parser.parse_args(argv)
    state_root = args.state_dir.expanduser().resolve() if args.state_dir else default_state_root()

    try:
        if args.cmd == "enroll":
            code = _cmd_enroll(args, state_root)
        elif args.cmd == "run":
            code = _cmd_run(args, state_root)
        elif args.cmd == "daemon":
            code = _cmd_daemon(args, state_root)
        elif args.cmd == "status":
            code = _cmd_status(args, state_root)
        elif args.cmd == "pause":
            code = _cmd_pause_resume(args, state_root, enabled=False)
        elif args.cmd == "resume":
            code = _cmd_pause_resume(args, state_root, enabled=True)
        elif args.cmd == "resolve":
            code = _cmd_resolve(args, state_root)
        elif args.cmd == "doctor":
            code = _cmd_doctor(args, state_root)
        else:
            code = 4
    except Exception as exc:
        _print_json({"ok": False, "error": str(exc)})
        code = 5
    sys.exit(code)


if __name__ == "__main__":
    main()
