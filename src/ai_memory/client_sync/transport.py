"""Sync v2 client transports: persistent SSH JSON-lines bridge and localhost HTTP (Section 4 & 7)."""

from __future__ import annotations

import json
import subprocess
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

from .config import TransportConfig


class TransportError(Exception):
    """Typed transport/HTTP error raised by SyncTransport without automatic retry."""

    def __init__(
        self,
        message: str,
        *,
        http_status: int | None = None,
        error_code: str = "transport_error",
        retryable: bool = True,
        retry_after_s: float | None = None,
    ) -> None:
        super().__init__(message)
        self.http_status = http_status
        self.error_code = error_code
        self.retryable = retryable
        self.retry_after_s = retry_after_s


class SyncTransport:
    """Abstract Sync v2 transport. Never retries mutating calls internally; SyncEngine owns retries."""

    def hello(self, payload: dict[str, Any]) -> dict[str, Any]:
        raise NotImplementedError

    def plan(self, payload: dict[str, Any]) -> dict[str, Any]:
        raise NotImplementedError

    def apply(self, payload: dict[str, Any]) -> dict[str, Any]:
        raise NotImplementedError

    def receipts(self, payload: dict[str, Any]) -> dict[str, Any]:
        raise NotImplementedError

    def status(self, payload: dict[str, Any]) -> dict[str, Any]:
        raise NotImplementedError

    def close(self) -> None:
        return


def _classify_http_error(status: int, err_obj: dict[str, Any]) -> TransportError:
    code = str(err_obj.get("code") or f"http_{status}")
    msg = str(err_obj.get("message") or f"HTTP {status}")
    details = err_obj.get("details") if isinstance(err_obj.get("details"), dict) else {}
    retry_ms = details.get("retry_after_ms")
    retry_after = max(1.0, min(300.0, float(retry_ms) / 1000.0)) if isinstance(retry_ms, (int, float)) else None
    retryable = status in (429, 502, 503, 504)
    return TransportError(msg, http_status=status, error_code=code, retryable=retryable, retry_after_s=retry_after)


class HttpSyncTransport(SyncTransport):
    """Direct loopback HTTP transport for local server or integration testing."""

    def __init__(self, base_url: str, token: str, *, timeout_s: float = 30.0) -> None:
        self._base_url = base_url.rstrip("/")
        self._token = token.strip()
        self._timeout_s = timeout_s

    def _call(self, endpoint: str, payload: dict[str, Any], *, timeout_s: float | None = None) -> dict[str, Any]:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        req = urllib.request.Request(
            f"{self._base_url}{endpoint}",
            data=body,
            headers={"Authorization": f"Bearer {self._token}", "Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout_s or self._timeout_s) as resp:
                parsed = json.loads(resp.read().decode("utf-8"))
                return parsed.get("data", parsed)
        except urllib.error.HTTPError as herr:
            try:
                err_json = json.loads(herr.read().decode("utf-8"))
                err_obj = err_json.get("error") if isinstance(err_json, dict) else {}
            except Exception:
                err_obj = {}
            raise _classify_http_error(herr.code, err_obj or {}) from herr
        except Exception as exc:
            raise TransportError(str(exc), error_code="transport_error", retryable=True) from exc

    def hello(self, payload: dict[str, Any]) -> dict[str, Any]:
        return self._call("/v2/sync/hello", payload)

    def plan(self, payload: dict[str, Any]) -> dict[str, Any]:
        return self._call("/v2/sync/plan", payload)

    def apply(self, payload: dict[str, Any]) -> dict[str, Any]:
        return self._call("/v2/sync/apply", payload, timeout_s=120.0)

    def receipts(self, payload: dict[str, Any]) -> dict[str, Any]:
        return self._call("/v2/sync/receipts", payload)

    def status(self, payload: dict[str, Any]) -> dict[str, Any]:
        return self._call("/v2/sync/status", payload)


class SshBridgeSyncTransport(SyncTransport):
    """Persistent constrained SSH JSON-lines bridge transport (Section 4)."""

    def __init__(self, cfg: TransportConfig) -> None:
        self._cfg = cfg
        self._proc: subprocess.Popen[bytes] | None = None
        self._seq = 0

    def _ensure_proc(self) -> subprocess.Popen[bytes]:
        if self._proc is not None and self._proc.poll() is None:
            return self._proc
        if not self._cfg.host_alias or not self._cfg.profile:
            raise TransportError(
                "SSH transport requires host_alias and profile",
                http_status=400,
                error_code="validation_failed",
                retryable=False,
            )
        cmd = [
            "ssh",
            "-o",
            "BatchMode=yes",
            "-o",
            "ForwardAgent=no",
            "-T",
            self._cfg.host_alias,
            self._cfg.remote_python,
            self._cfg.remote_bridge,
            "--profile",
            self._cfg.profile,
        ]
        try:
            self._proc = subprocess.Popen(
                cmd,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
            )
            return self._proc
        except Exception as exc:
            raise TransportError(f"Failed to launch SSH bridge: {exc}", retryable=True) from exc

    def _rpc(self, op: str, payload: dict[str, Any]) -> dict[str, Any]:
        proc = self._ensure_proc()
        assert proc.stdin is not None and proc.stdout is not None
        self._seq += 1
        frame = json.dumps({"id": self._seq, "op": op, "body": payload}, ensure_ascii=False).encode("utf-8") + b"\n"
        try:
            proc.stdin.write(frame)
            proc.stdin.flush()
            line = proc.stdout.readline()
        except Exception as exc:
            self.close()
            raise TransportError(f"SSH bridge I/O error: {exc}", retryable=True) from exc
        if not line:
            self.close()
            raise TransportError("SSH bridge closed unexpectedly", retryable=True)
        resp = json.loads(line.decode("utf-8"))
        if resp.get("ok"):
            data = resp.get("data")
            return data.get("data", data) if isinstance(data, dict) else {}
        status = int(resp.get("http_status") or 503)
        err = resp.get("error") if isinstance(resp.get("error"), dict) else {}
        raise _classify_http_error(status, err)

    def hello(self, payload: dict[str, Any]) -> dict[str, Any]:
        return self._rpc("hello", payload)

    def plan(self, payload: dict[str, Any]) -> dict[str, Any]:
        return self._rpc("plan", payload)

    def apply(self, payload: dict[str, Any]) -> dict[str, Any]:
        return self._rpc("apply", payload)

    def receipts(self, payload: dict[str, Any]) -> dict[str, Any]:
        return self._rpc("receipts", payload)

    def status(self, payload: dict[str, Any]) -> dict[str, Any]:
        return self._rpc("status", payload)

    def close(self) -> None:
        if self._proc is not None:
            try:
                if self._proc.stdin:
                    self._proc.stdin.close()
                self._proc.terminate()
                self._proc.wait(timeout=3)
            except Exception:
                try:
                    self._proc.kill()
                except Exception:
                    pass
            self._proc = None


def build_transport(cfg: TransportConfig) -> SyncTransport:
    if cfg.kind == "http_local":
        token = ""
        if cfg.token_file:
            p = Path(cfg.token_file).expanduser()
            if p.is_file():
                token = p.read_text(encoding="utf-8").strip()
        return HttpSyncTransport(cfg.http_url, token)
    return SshBridgeSyncTransport(cfg)
