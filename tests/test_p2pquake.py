import json
import os
import socket
import struct
import sys
import threading
import time
import unittest
from datetime import datetime

sys.path.insert(0, os.path.join(os.path.dirname(__file__),
                                "..", "p2pquake", "app"))

import p2p
from main import Bridge, DEFAULTS
from ws_client import WsConnection, encode_frame


def server_frame(opcode, payload, fin=True):
    b0 = (0x80 if fin else 0) | opcode
    n = len(payload)
    if n < 126:
        return bytes([b0, n]) + payload
    if n < 65536:
        return bytes([b0, 126]) + struct.pack(">H", n) + payload
    return bytes([b0, 127]) + struct.pack(">Q", n) + payload


class FakeWsServer(threading.Thread):
    """ハンドシェイク後に用意したフレーム列を送る最小サーバー。"""

    def __init__(self, frames):
        super().__init__(daemon=True)
        self.frames = frames
        self.received = []
        self.sock = socket.socket()
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.sock.bind(("127.0.0.1", 0))
        self.sock.listen(1)
        self.port = self.sock.getsockname()[1]

    def run(self):
        conn, _ = self.sock.accept()
        data = b""
        while b"\r\n\r\n" not in data:
            data += conn.recv(4096)
        import base64, hashlib
        key = [l.split(b": ", 1)[1] for l in data.split(b"\r\n")
               if l.lower().startswith(b"sec-websocket-key")][0]
        accept = base64.b64encode(hashlib.sha1(
            key + b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11").digest())
        conn.sendall(b"HTTP/1.1 101 Switching Protocols\r\n"
                     b"Upgrade: websocket\r\nConnection: Upgrade\r\n"
                     b"Sec-WebSocket-Accept: " + accept + b"\r\n\r\n")
        for f in self.frames:
            conn.sendall(f)
            time.sleep(0.02)
        conn.settimeout(2)
        try:
            while True:
                chunk = conn.recv(4096)
                if not chunk:
                    break
                self.received.append(chunk)
        except (socket.timeout, OSError):
            pass
        conn.close()


EEW = {
    "id": "eew1", "code": 556, "time": "2026/12/30 15:45:01.123",
    "test": False, "cancelled": False,
    "earthquake": {"originTime": "2026/12/30 15:44:50",
                   "arrivalTime": "2026/12/30 15:44:55",
                   "hypocenter": {"name": "遠州灘", "reduceName": "遠州灘",
                                  "latitude": 34.5, "longitude": 137.8,
                                  "depth": 20, "magnitude": 6.5}},
    "issue": {"time": "2026/12/30 15:45:00", "eventId": "20261230154450",
              "serial": "1"},
    "areas": [
        {"pref": "静岡県", "name": "静岡県西部", "scaleFrom": 40,
         "scaleTo": 50, "kindCode": "10",
         "arrivalTime": "2026/12/30 15:45:20"},
        {"pref": "愛知県", "name": "愛知県東部", "scaleFrom": 30,
         "scaleTo": 40, "kindCode": "10"},
    ],
}

QUAKE = {
    "id": "q1", "code": 551, "time": "2026/12/30 15:46:00.000",
    "issue": {"source": "気象庁", "time": "2026/12/30 15:46:00",
              "type": "DetailScale", "correct": "None"},
    "earthquake": {"time": "2026/12/30 15:44:50",
                   "hypocenter": {"name": "遠州灘", "latitude": 34.5,
                                  "longitude": 137.8, "depth": 20,
                                  "magnitude": 6.5},
                   "maxScale": 50, "domesticTsunami": "Watch",
                   "foreignTsunami": "None"},
    "points": [
        {"pref": "静岡県", "addr": "浜松市中央区", "isArea": False, "scale": 45},
        {"pref": "静岡県", "addr": "静岡市葵区", "isArea": False, "scale": 40},
        {"pref": "愛知県", "addr": "豊橋市", "isArea": False, "scale": 50},
    ],
    "comments": {"freeFormComment": ""},
}


class TestEnrich(unittest.TestCase):
    def test_eew_local(self):
        now = datetime(2026, 12, 30, 15, 45, 5, tzinfo=p2p.JST)
        info = p2p.enrich_eew(EEW, "静岡県", now)
        self.assertTrue(info["is_local"])
        self.assertEqual(info["local_scale_to"], 50)
        self.assertEqual(info["local_scale_label"], "5強")
        self.assertEqual(info["seconds_to_arrival"], 15.0)
        self.assertIn("静岡県は震度5強程度", info["summary"])

    def test_eew_cancelled_no_earthquake(self):
        msg = {"id": "x", "code": 556, "cancelled": True,
               "issue": {"time": "t", "eventId": "e", "serial": "2"}}
        info = p2p.enrich_eew(msg, "静岡県", datetime.now(p2p.JST))
        self.assertTrue(info["cancelled"])
        self.assertFalse(info["is_local"])

    def test_quake_local_and_near(self):
        info = p2p.enrich_quake(QUAKE, "静岡県", ["浜松", "静岡"])
        self.assertEqual(info["local_scale"], 45)
        self.assertEqual(info["near_scale"], 45)
        self.assertEqual(info["max_scale_label"], "5強")
        self.assertEqual(info["domestic_tsunami_label"], "津波注意報")

    def test_tsunami(self):
        msg = {"id": "t1", "code": 552, "cancelled": False,
               "issue": {"source": "気象庁", "time": "2026/12/30 15:47:00",
                         "type": "Focus"},
               "areas": [{"grade": "Warning", "immediate": False,
                          "name": "静岡県",
                          "firstHeight": {"arrivalTime": "2026/12/30 16:00:00"},
                          "maxHeight": {"description": "３ｍ", "value": 3}}]}
        info = p2p.enrich_tsunami(msg, ["浜松", "静岡"])
        self.assertEqual(info["grade_label"], "津波警報")
        self.assertTrue(info["is_local"])

    def test_parse_time_variants(self):
        self.assertIsNotNone(p2p.parse_time("2026/12/30 15:45:01.123"))
        self.assertIsNotNone(p2p.parse_time("2026-12-30T15:45:01+09:00"))
        self.assertIsNone(p2p.parse_time("不明"))


class TestWsClient(unittest.TestCase):
    def test_text_ping_fragment(self):
        payload = json.dumps(EEW).encode()
        frames = [
            server_frame(9, b"hb"),                       # ping -> pong 期待
            server_frame(1, payload[:50], fin=False),     # 断片化
            server_frame(0, payload[50:]),
            server_frame(1, b"x" * 70000),                # 127 長
        ]
        srv = FakeWsServer(frames)
        srv.start()
        conn = WsConnection(f"ws://127.0.0.1:{srv.port}/v2/ws")
        conn.connect()
        msg = conn.read_message(timeout=5)
        self.assertEqual(json.loads(msg)["code"], 556)
        msg2 = conn.read_message(timeout=5)
        self.assertEqual(len(msg2), 70000)
        conn.close()
        time.sleep(0.2)
        joined = b"".join(srv.received)
        self.assertIn(b"\x8a", joined)  # pong フレーム (masked, opcode A)

    def test_encode_frame_masking(self):
        frame = encode_frame(1, b"hello", mask_key=b"\x01\x02\x03\x04")
        self.assertEqual(frame[0], 0x81)
        self.assertEqual(frame[1], 0x80 | 5)
        unmasked = bytes(b ^ b"\x01\x02\x03\x04"[i % 4]
                         for i, b in enumerate(frame[6:]))
        self.assertEqual(unmasked, b"hello")


class TestBridgeDispatch(unittest.TestCase):
    def make_bridge(self):
        opts = dict(DEFAULTS)
        opts["mqtt_host"] = "127.0.0.1"   # キュー投入だけ確認 (接続しない)
        return Bridge(opts)

    def test_eew_dispatch_and_dedupe(self):
        b = self.make_bridge()
        raw = json.dumps(EEW).encode()
        b.handle_message(raw, time.monotonic())
        b.handle_message(raw, time.monotonic())  # 重複 id は捨てる
        self.assertEqual(b.event_q.qsize(), 1)
        prio, _, event_type, data = b.event_q.get()
        self.assertEqual((prio, event_type), (0, "p2pquake_eew"))
        self.assertEqual(data["local_scale_to"], 50)
        self.assertTrue(b.state.eew_active)
        topics = []
        while not b.mqtt_q.empty():
            topics.append(b.mqtt_q.get()[2])
        self.assertIn("p2pquake/event/eew", topics)
        self.assertIn("p2pquake/eew/state", topics)

    def test_areapeers_ignored(self):
        b = self.make_bridge()
        b.handle_message(json.dumps(
            {"id": "a", "code": 555, "areas": []}).encode(),
            time.monotonic())
        self.assertEqual(b.event_q.qsize(), 0)


class TestMqttPublisher(unittest.TestCase):
    def test_connect_publish_lwt(self):
        from mqtt_client import MqttPublisher
        received = []

        def broker():
            srv = socket.socket()
            srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            srv.bind(("127.0.0.1", 0))
            srv.listen(1)
            broker.port = srv.getsockname()[1]
            conn, _ = srv.accept()
            conn.settimeout(5)
            data = conn.recv(4096)          # CONNECT
            received.append(data)
            conn.sendall(b"\x20\x02\x00\x00")  # CONNACK
            data = conn.recv(4096)          # PUBLISH
            received.append(data)
            conn.close()
            srv.close()

        t = threading.Thread(target=broker, daemon=True)
        t.start()
        time.sleep(0.2)
        pub = MqttPublisher("127.0.0.1", broker.port, "user", "pass",
                            use_tls=False, will_topic="p2pquake/status",
                            will_payload="offline")
        pub.connect()
        pub.publish("p2pquake/eew/state", "ON", retain=True)
        t.join(timeout=5)
        connect_pkt, publish_pkt = received
        self.assertIn(b"p2pquake/status", connect_pkt)   # LWT
        self.assertIn(b"offline", connect_pkt)
        self.assertEqual(publish_pkt[0], 0x31)           # PUBLISH + retain
        self.assertIn(b"p2pquake/eew/state", publish_pkt)
        pub.drop()


if __name__ == "__main__":
    unittest.main()
