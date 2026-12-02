"""Lightweight localhost HTTP + MCP Streamable HTTP server with Bearer token auth."""

from __future__ import annotations

import json
from pathlib import Path
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from .core import MemoryCore
from .errors import MemoryServiceError
from .mcp_server import handle_jsonrpc
from .sync_models import MAX_PLAN_BYTES, loads_strict_json
from .ui_auth import BrowserAuth, check_browser_origin

MAX_REQUEST_BYTES = 32 * 1024 * 1024  # 32 MiB cap


def _extract_bearer(auth_header: str | None) -> str | None:
    if not auth_header:
        return None
    parts = auth_header.strip().split(" ", 1)
    if len(parts) == 2 and parts[0].lower() == "bearer":
        return parts[1].strip()
    return None


def make_http_server(core: MemoryCore, *, host: str | None = None, port: int | None = None) -> ThreadingHTTPServer:
    bind_host = host or core.config.http_host
    bind_port = port if port is not None else core.config.http_port
    browser_auth = BrowserAuth()

    class MemoryRequestHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args: Any) -> None:
            # Default to operational metadata only; never log personal content
            return

        def _send_json(
            self, status: int, payload: dict[str, Any], cookie: str | None = None, *, close_conn: bool = False
        ) -> None:
            body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            if close_conn:
                self.close_connection = True
                self.send_header("Connection", "close")
            if cookie:
                self.send_header("Set-Cookie", cookie)
            self.end_headers()
            self.wfile.write(body)

        def _read_json(self, *, max_bytes: int = MAX_REQUEST_BYTES, strict: bool = False) -> dict[str, Any]:
            length = int(self.headers.get("Content-Length", "0"))
            if length <= 0:
                raise MemoryServiceError("validation_failed", "Invalid or empty request body")
            if length > max_bytes:
                raise MemoryServiceError("too_large", f"Request body ({length} bytes) exceeds limit ({max_bytes} bytes)")
            raw = self.rfile.read(length)
            if strict:
                return loads_strict_json(raw)
            try:
                parsed = json.loads(raw.decode("utf-8"))
            except Exception as exc:
                raise MemoryServiceError("validation_failed", f"Malformed JSON body: {exc}") from exc
            if not isinstance(parsed, dict):
                raise MemoryServiceError("validation_failed", "Request body must be a JSON object")
            return parsed

        def do_GET(self) -> None:
            assets = {"/": ("index.html", "text/html"), "/tui": ("index.html", "text/html"),
                      "/tui/": ("index.html", "text/html"), "/ui/app.js": ("app.js", "text/javascript"),
                      "/ui/style.css": ("style.css", "text/css")}
            if self.path in assets:
                name, mime = assets[self.path]
                path = Path(__file__).parent / "web" / name
                if not path.is_file():
                    self._send_json(HTTPStatus.NOT_FOUND, {"ok": False})
                    return
                data = path.read_bytes()
                self.send_response(HTTPStatus.OK)
                self.send_header("Content-Type", mime + "; charset=utf-8")
                self.send_header("Content-Length", str(len(data)))
                self.send_header("Cache-Control", "no-store")
                self.send_header("X-Content-Type-Options", "nosniff")
                self.send_header("Content-Security-Policy", "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src 'self' data:; frame-ancestors 'none'; base-uri 'none'; form-action 'none'")
                self.end_headers()
                self.wfile.write(data)
                return
            if self.path == "/health":
                self._send_json(HTTPStatus.OK, core.health())
                return
            self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": {"code": "not_found_or_unavailable", "message": "Not found"}})

        def do_POST(self) -> None:
            body_read = False
            try:
                token = _extract_bearer(self.headers.get("Authorization"))
                if self.path == "/v1/ui/login":
                    check_browser_origin(self.headers)
                    body = self._read_json()
                    body_read = True
                    session = browser_auth.login(body.get("ticket"))
                    self._send_json(HTTPStatus.OK, {"ok": True}, "ghostshell_ui=" + session + "; HttpOnly; SameSite=Strict; Path=/; Max-Age=43200")
                    return
                if not token:
                    check_browser_origin(self.headers)
                    token = browser_auth.token(self.headers.get("Cookie"))
                client = core.access.authenticate(token)
                is_sync_v2 = self.path.startswith("/v2/sync/")
                if self.path == "/v2/sync/apply":
                    limit = core.config.sync_v2_max_request_bytes
                elif self.path == "/v2/sync/plan":
                    limit = MAX_PLAN_BYTES
                else:
                    limit = MAX_REQUEST_BYTES
                body = self._read_json(max_bytes=limit, strict=is_sync_v2)
                body_read = True
                if self.path == "/v1/ui/ticket":
                    self._send_json(HTTPStatus.OK, {"ticket": browser_auth.issue(token), "expires_in": 60})
                    return
            except MemoryServiceError as exc:
                self._send_json(
                    exc.http_status,
                    {"ok": False, "error": exc.to_dict(), "policy_version": core.config.policy_version},
                    close_conn=not body_read,
                )
                return

            if self.path.startswith("/v2/sync/"):
                try:
                    if self.path == "/v2/sync/hello":
                        data = core.sync_v2.hello(client=client, payload=body)
                    elif self.path == "/v2/sync/plan":
                        data = core.sync_v2.plan(client=client, payload=body)
                    elif self.path == "/v2/sync/apply":
                        data = core.sync_v2.apply(client=client, payload=body)
                    elif self.path == "/v2/sync/receipts":
                        data = core.sync_v2.receipts(client=client, payload=body)
                    elif self.path == "/v2/sync/status":
                        data = core.sync_v2.status(client=client, payload=body)
                    else:
                        raise MemoryServiceError("not_found_or_unavailable", "Unknown sync v2 endpoint")
                    self._send_json(HTTPStatus.OK, {"ok": True, "data": data})
                except MemoryServiceError as exc:
                    self._send_json(exc.http_status, {"ok": False, "error": exc.to_dict()})
                return

            if self.path == "/v1/ui/session":
                self._send_json(HTTPStatus.OK, {"ok": True, "label": client.label, "allowed_scopes": list(client.allowed_scopes), "can_write": client.can_write})
                return
            if self.path == "/v1/ui/logout":
                browser_auth.logout(self.headers.get("Cookie"))
                self._send_json(HTTPStatus.OK, {"ok": True}, "ghostshell_ui=; HttpOnly; SameSite=Strict; Path=/; Max-Age=0")
                return

            if self.path == "/v1/ops":
                envelope = core.dispatch(
                    client=client,
                    operation=str(body.get("operation") or ""),
                    payload=body.get("input"),
                    context_id=body.get("context_id"),
                    idempotency_key=body.get("idempotency_key"),
                )
                status = HTTPStatus.OK
                if not envelope.get("ok"):
                    code = envelope.get("error", {}).get("code", "validation_failed")
                    status = MemoryServiceError(code, "").http_status
                self._send_json(status, envelope)
                return

            if self.path == "/mcp":
                resp = handle_jsonrpc(core, client, body)
                if resp is None:
                    self.send_response(HTTPStatus.ACCEPTED)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                self._send_json(HTTPStatus.OK, resp)
                return

            self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": {"code": "not_found_or_unavailable", "message": "Not found"}})

    return ThreadingHTTPServer((bind_host, bind_port), MemoryRequestHandler)
