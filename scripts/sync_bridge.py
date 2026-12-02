"""Constrained SSH JSON-lines bridge for Sync v2 (Section 4).

Ignores SSH_ORIGINAL_COMMAND, accepts only fixed typed operations (hello, plan, apply,
receipts, status), enforces a 36 MiB line limit, reads the bound profile token strictly
from ~/.config/ai-memory/clients/<profile>.token, and prints JSON lines only to stdout.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
import urllib.error
import urllib.request
from pathlib import Path

MAX_LINE_BYTES = 36 * 1024 * 1024  # 36 MiB frame limit
ALLOWED_ENDPOINTS = {
    "hello": "/v2/sync/hello",
    "plan": "/v2/sync/plan",
    "apply": "/v2/sync/apply",
    "receipts": "/v2/sync/receipts",
    "status": "/v2/sync/status",
}
_PROFILE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")


def _write_json(obj: dict) -> None:
    sys.stdout.write(json.dumps(obj, ensure_ascii=False) + "\n")
    sys.stdout.flush()


def main() -> None:
    parser = argparse.ArgumentParser(description="Constrained Sync v2 SSH JSON-lines bridge")
    parser.add_argument("--profile", required=True, help="Bound client token profile name")
    parser.add_argument("--port", type=int, default=8765)
    args = parser.parse_args()

    if not _PROFILE_RE.match(args.profile):
        _write_json({"ok": False, "error": {"code": "validation_failed", "message": "Invalid profile name"}})
        sys.exit(2)

    token_path = Path.home() / ".config" / "ai-memory" / "clients" / f"{args.profile}.token"
    if not token_path.is_file():
        _write_json({"ok": False, "error": {"code": "authentication_required", "message": "Profile token missing"}})
        sys.exit(2)
    token = token_path.read_text(encoding="utf-8").strip()

    for raw_line in sys.stdin.buffer:
        if not raw_line.strip():
            continue
        if len(raw_line) > MAX_LINE_BYTES:
            _write_json(
                {
                    "id": None,
                    "ok": False,
                    "http_status": 413,
                    "error": {"code": "too_large", "message": "Frame exceeds 36 MiB limit"},
                }
            )
            continue

        req_id = None
        try:
            frame = json.loads(raw_line.decode("utf-8"))
            if not isinstance(frame, dict):
                raise ValueError("Frame must be a JSON object")
            req_id = frame.get("id")
            op = str(frame.get("op") or "")
            if op not in ALLOWED_ENDPOINTS:
                _write_json(
                    {
                        "id": req_id,
                        "ok": False,
                        "http_status": 400,
                        "error": {"code": "validation_failed", "message": f"Disallowed operation: {op}"},
                    }
                )
                continue
            body_bytes = json.dumps(frame.get("body") or {}, ensure_ascii=False).encode("utf-8")
            http_req = urllib.request.Request(
                f"http://127.0.0.1:{args.port}{ALLOWED_ENDPOINTS[op]}",
                data=body_bytes,
                headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
                method="POST",
            )
            try:
                with urllib.request.urlopen(http_req, timeout=120) as resp:
                    resp_body = json.loads(resp.read().decode("utf-8"))
                    _write_json({"id": req_id, "ok": True, "http_status": resp.status, "data": resp_body})
            except urllib.error.HTTPError as herr:
                try:
                    err_json = json.loads(herr.read().decode("utf-8"))
                except Exception:
                    err_json = {"error": {"code": "processing_failed", "message": f"HTTP {herr.code}"}}
                _write_json(
                    {
                        "id": req_id,
                        "ok": False,
                        "http_status": herr.code,
                        "error": err_json.get("error") or err_json,
                    }
                )
        except Exception:
            _write_json(
                {
                    "id": req_id,
                    "ok": False,
                    "http_status": 503,
                    "error": {"code": "temporarily_unavailable", "message": "Bridge transport error"},
                }
            )


if __name__ == "__main__":
    main()
