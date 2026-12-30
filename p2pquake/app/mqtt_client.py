"""標準ライブラリのみの MQTT 3.1.1 publish クライアント。

Discovery / state / event トピックへの publish 専用 (subscribe しない)。
QoS 0 + TCP_NODELAY で速報経路を短くし、LWT で availability を落とす。
TLS は証明書検証つきが既定 (muse-medication と同じ方針)。
"""
from __future__ import annotations

import socket
import ssl
import threading
import time


def _enc_len(n: int) -> bytes:
    out = bytearray()
    while True:
        b = n % 128
        n //= 128
        if n:
            out.append(b | 0x80)
        else:
            out.append(b)
            return bytes(out)


def _enc_str(s: str) -> bytes:
    b = s.encode()
    return len(b).to_bytes(2, "big") + b


def _packet(kind: int, payload: bytes) -> bytes:
    return bytes([kind]) + _enc_len(len(payload)) + payload


def normalize_ca(ca: str) -> str:
    """HA オプションフォームで改行が潰れた PEM を復元する。"""
    ca = (ca or "").strip()
    if not ca or "\n" in ca:
        return ca
    for marker in ("-----BEGIN CERTIFICATE-----", "-----END CERTIFICATE-----"):
        ca = ca.replace(marker, f"\n{marker}\n")
    lines = []
    for part in ca.split("\n"):
        part = part.strip()
        if not part:
            continue
        if part.startswith("-----"):
            lines.append(part)
        else:
            lines.extend(part[i:i + 64] for i in range(0, len(part), 64))
    return "\n".join(lines) + "\n"


class MqttPublisher:
    def __init__(self, host: str, port: int, username: str, password: str,
                 use_tls: bool = True, ca_pem: str = "",
                 client_id: str = "ha-p2pquake",
                 will_topic: str = "", will_payload: str = "offline",
                 keepalive: int = 60):
        self.host, self.port = host, port
        self.username, self.password = username, password
        self.use_tls, self.ca_pem = use_tls, normalize_ca(ca_pem)
        self.client_id = client_id
        self.will_topic, self.will_payload = will_topic, will_payload
        self.keepalive = keepalive
        self.sock: socket.socket | None = None
        self._lock = threading.Lock()
        self._last_send = 0.0

    @property
    def connected(self) -> bool:
        return self.sock is not None

    def connect(self) -> None:
        raw = socket.create_connection((self.host, self.port), timeout=10)
        raw.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        if self.use_tls:
            ctx = ssl.create_default_context(
                cadata=self.ca_pem if self.ca_pem else None)
            sock = ctx.wrap_socket(raw, server_hostname=self.host)
        else:
            sock = raw
        flags = 0x02  # clean session
        payload = _enc_str(self.client_id)
        if self.will_topic:
            flags |= 0x04 | 0x20  # will + will retain
            payload += _enc_str(self.will_topic) + _enc_str(self.will_payload)
        if self.username:
            flags |= 0x80
            payload += _enc_str(self.username)
            if self.password:
                flags |= 0x40
                payload += _enc_str(self.password)
        variable = _enc_str("MQTT") + bytes([4, flags]) + \
            self.keepalive.to_bytes(2, "big")
        sock.settimeout(10)
        sock.sendall(_packet(0x10, variable + payload))
        resp = self._read_exact(sock, 4)
        if resp[0] != 0x20 or resp[3] != 0:
            sock.close()
            raise ConnectionError(f"MQTT CONNACK refused: {resp.hex()}")
        sock.settimeout(None)
        self.sock = sock
        self._last_send = time.monotonic()

    @staticmethod
    def _read_exact(sock: socket.socket, n: int) -> bytes:
        data = bytearray()
        while len(data) < n:
            chunk = sock.recv(n - len(data))
            if not chunk:
                raise ConnectionError("MQTT connection closed")
            data += chunk
        return bytes(data)

    def publish(self, topic: str, payload: str, retain: bool = False) -> None:
        if self.sock is None:
            raise ConnectionError("MQTT not connected")
        body = _enc_str(topic) + payload.encode()
        with self._lock:
            self.sock.sendall(_packet(0x30 | (0x01 if retain else 0), body))
            self._last_send = time.monotonic()

    def ping_if_needed(self) -> None:
        if self.sock is not None and \
                time.monotonic() - self._last_send > self.keepalive * 0.7:
            with self._lock:
                self.sock.sendall(b"\xc0\x00")
                self._last_send = time.monotonic()

    def close(self) -> None:
        sock, self.sock = self.sock, None
        if sock is not None:
            try:
                sock.sendall(b"\xe0\x00")  # DISCONNECT (LWT は発火しない)
            except OSError:
                pass
            try:
                sock.close()
            except OSError:
                pass

    def drop(self) -> None:
        """異常時: DISCONNECT を送らず閉じる (LWT が offline を出す)。"""
        sock, self.sock = self.sock, None
        if sock is not None:
            try:
                sock.close()
            except OSError:
                pass
