"""標準ライブラリのみの WebSocket クライアント (RFC 6455)。

P2P地震情報 WebSocket API 用。外部依存なしでアドオンイメージを軽く保ち、
受信経路を短くする: TCP_NODELAY、フレームを直接読み、テキストメッセージを
そのままコールバックへ渡す。ping には即 pong を返し、こちらからも定期 ping
で死活確認する (応答もデータも一定時間なければ切断扱いにして再接続させる)。
"""
from __future__ import annotations

import base64
import hashlib
import os
import socket
import ssl
import struct
import threading
import time
from urllib.parse import urlparse

_GUID = b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

OP_CONT, OP_TEXT, OP_BINARY, OP_CLOSE, OP_PING, OP_PONG = 0, 1, 2, 8, 9, 10


class WsClosed(Exception):
    pass


def encode_frame(opcode: int, payload: bytes, mask_key: bytes | None = None) -> bytes:
    """クライアント→サーバーフレーム (マスク必須)。"""
    if mask_key is None:
        mask_key = os.urandom(4)
    header = bytearray([0x80 | opcode])
    n = len(payload)
    if n < 126:
        header.append(0x80 | n)
    elif n < 65536:
        header.append(0x80 | 126)
        header += struct.pack(">H", n)
    else:
        header.append(0x80 | 127)
        header += struct.pack(">Q", n)
    header += mask_key
    masked = bytes(b ^ mask_key[i % 4] for i, b in enumerate(payload))
    return bytes(header) + masked


class WsConnection:
    def __init__(self, url: str, user_agent: str = "ha-p2pquake",
                 connect_timeout: float = 10.0):
        self.url = url
        self.user_agent = user_agent
        self.connect_timeout = connect_timeout
        self.sock: socket.socket | None = None
        self._buf = bytearray()
        self._send_lock = threading.Lock()
        self.last_frame_at = 0.0  # monotonic

    # -- 接続 -------------------------------------------------------------
    def connect(self) -> None:
        u = urlparse(self.url)
        host = u.hostname
        port = u.port or (443 if u.scheme == "wss" else 80)
        path = u.path or "/"
        if u.query:
            path += "?" + u.query
        raw = socket.create_connection((host, port), timeout=self.connect_timeout)
        raw.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        raw.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
        if u.scheme == "wss":
            ctx = ssl.create_default_context()
            sock = ctx.wrap_socket(raw, server_hostname=host)
        else:
            sock = raw
        key = base64.b64encode(os.urandom(16)).decode()
        req = (
            f"GET {path} HTTP/1.1\r\n"
            f"Host: {host}:{port}\r\n"
            "Upgrade: websocket\r\n"
            "Connection: Upgrade\r\n"
            f"Sec-WebSocket-Key: {key}\r\n"
            "Sec-WebSocket-Version: 13\r\n"
            f"User-Agent: {self.user_agent}\r\n"
            "\r\n"
        )
        sock.sendall(req.encode())
        # ヘッダ終端まで読む。余りはフレームバッファへ。
        data = bytearray()
        sock.settimeout(self.connect_timeout)
        while b"\r\n\r\n" not in data:
            chunk = sock.recv(4096)
            if not chunk:
                sock.close()
                raise WsClosed("handshake: connection closed")
            data += chunk
            if len(data) > 65536:
                sock.close()
                raise WsClosed("handshake: header too large")
        head, _, rest = bytes(data).partition(b"\r\n\r\n")
        status = head.split(b"\r\n", 1)[0].decode("latin1")
        if " 101" not in status:
            sock.close()
            raise WsClosed(f"handshake failed: {status}")
        expect = base64.b64encode(
            hashlib.sha1(key.encode() + _GUID).digest()).decode()
        if expect.encode() not in head:
            sock.close()
            raise WsClosed("handshake: bad Sec-WebSocket-Accept")
        self.sock = sock
        self._buf = bytearray(rest)
        self.last_frame_at = time.monotonic()

    def close(self) -> None:
        sock, self.sock = self.sock, None
        if sock is not None:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                sock.close()
            except OSError:
                pass

    # -- 送信 -------------------------------------------------------------
    def _send(self, opcode: int, payload: bytes = b"") -> None:
        if self.sock is None:
            raise WsClosed("not connected")
        with self._send_lock:
            self.sock.sendall(encode_frame(opcode, payload))

    def send_ping(self) -> None:
        self._send(OP_PING, b"ha-p2pquake")

    # -- 受信 -------------------------------------------------------------
    def _fill(self, n: int, deadline: float) -> bytes:
        while len(self._buf) < n:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError
            self.sock.settimeout(remaining)
            try:
                chunk = self.sock.recv(65536)
            except socket.timeout:
                raise TimeoutError
            if not chunk:
                raise WsClosed("connection closed by peer")
            self._buf += chunk
        out = bytes(self._buf[:n])
        del self._buf[:n]
        return out

    def _read_frame(self, deadline: float) -> tuple[bool, int, bytes]:
        b0, b1 = self._fill(2, deadline)
        fin = bool(b0 & 0x80)
        opcode = b0 & 0x0F
        masked = bool(b1 & 0x80)
        length = b1 & 0x7F
        if length == 126:
            length = struct.unpack(">H", self._fill(2, deadline))[0]
        elif length == 127:
            length = struct.unpack(">Q", self._fill(8, deadline))[0]
        mask_key = self._fill(4, deadline) if masked else None
        payload = self._fill(length, deadline) if length else b""
        if mask_key:
            payload = bytes(b ^ mask_key[i % 4] for i, b in enumerate(payload))
        self.last_frame_at = time.monotonic()
        return fin, opcode, payload

    def read_message(self, timeout: float) -> bytes | None:
        """テキスト/バイナリメッセージを1件返す。timeout なら None。

        ping には即 pong、close は WsClosed。断片化フレームは結合する。
        """
        deadline = time.monotonic() + timeout
        parts: list[bytes] = []
        while True:
            try:
                fin, opcode, payload = self._read_frame(deadline)
            except TimeoutError:
                return None
            if opcode == OP_PING:
                try:
                    self._send(OP_PONG, payload)
                except OSError as e:
                    raise WsClosed(str(e))
                continue
            if opcode == OP_PONG:
                continue
            if opcode == OP_CLOSE:
                try:
                    self._send(OP_CLOSE, payload[:2])
                except OSError:
                    pass
                raise WsClosed("close frame from server")
            parts.append(payload)
            if fin:
                return b"".join(parts)
