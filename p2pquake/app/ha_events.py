"""Supervisor プロキシ経由で HA イベントを発火する。

keep-alive 接続を張りっぱなしにして、速報時に TCP/TLS ハンドシェイクを
挟まない。定期 ping で接続を温め、切れていたら張り直す。
ローカル開発用に P2P_HA_API_BASE / SUPERVISOR_TOKEN 環境変数で差し替え可。
"""
from __future__ import annotations

import http.client
import json
import os
import threading
import time
from urllib.parse import urlparse


def _token_from_s6_env() -> str:
    """with-contenv を通らない起動でも拾えるよう s6 の環境ファイルを見る。"""
    try:
        with open("/run/s6/container_environment/SUPERVISOR_TOKEN",
                  encoding="utf-8") as f:
            return f.read().strip()
    except OSError:
        return ""


class HaEventFirer:
    def __init__(self, base: str | None = None, token: str | None = None,
                 timeout: float = 3.0):
        self.base = (base or os.environ.get("P2P_HA_API_BASE")
                     or "http://supervisor/core/api").rstrip("/")
        self.token = token if token is not None else (
            os.environ.get("SUPERVISOR_TOKEN", "") or _token_from_s6_env())
        self.timeout = timeout
        u = urlparse(self.base)
        self._scheme = u.scheme or "http"
        self._host = u.hostname or "supervisor"
        self._port = u.port
        self._prefix = u.path.rstrip("/")
        self._conn: http.client.HTTPConnection | None = None
        self._lock = threading.Lock()
        self.last_ok_at = 0.0

    def _connect(self) -> http.client.HTTPConnection:
        cls = (http.client.HTTPSConnection if self._scheme == "https"
               else http.client.HTTPConnection)
        conn = cls(self._host, self._port, timeout=self.timeout)
        conn.connect()
        import socket as _s
        conn.sock.setsockopt(_s.IPPROTO_TCP, _s.TCP_NODELAY, 1)
        self._conn = conn
        return conn

    def _request(self, method: str, path: str, body: bytes | None) -> int:
        headers = {"Content-Type": "application/json"}
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        last_exc: Exception | None = None
        for attempt in range(2):
            try:
                conn = self._conn or self._connect()
                conn.request(method, self._prefix + path, body=body,
                             headers=headers)
                resp = conn.getresponse()
                resp.read()
                if resp.status >= 400:
                    raise ConnectionError(f"HA API {resp.status} {path}")
                self.last_ok_at = time.monotonic()
                return resp.status
            except Exception as e:  # 切れた keep-alive を張り直して1回だけ再試行
                last_exc = e
                self._drop()
                if attempt == 1:
                    raise
        raise last_exc  # pragma: no cover

    def _drop(self) -> None:
        conn, self._conn = self._conn, None
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass

    def fire(self, event_type: str, data: dict) -> None:
        body = json.dumps(data, ensure_ascii=False).encode()
        with self._lock:
            self._request("POST", f"/events/{event_type}", body)

    def ping(self) -> bool:
        try:
            with self._lock:
                self._request("GET", "/", None)
            return True
        except Exception:
            return False
