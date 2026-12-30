"""P2P地震情報 → Home Assistant ブリッジ (アドオン本体)。

設計の要点 (速報の機動力・低遅延・即効性・安定性):
- WebSocket 常時接続1本 (仕様: 2接続/IP まで)。ポーリングしない。
- 受信スレッドは JSON 解析と重複除去 (id) だけして即キューへ。
  HA イベント発火と MQTT publish は別ワーカーが並行して行い、
  どちらかが遅れても受信と他方を止めない。EEW は優先キュー。
- HA イベントは Supervisor プロキシへの keep-alive 接続で発火
  (速報時に接続確立を挟まない)。MQTT も常時接続 QoS 0。
- 切断時は指数バックオフ+jitter で再接続。長く生きていた接続
  (サンドボックスの10分強制切断など) は即再接続。
- 再接続後は /v2/history で地震情報・津波予報の「状態だけ」追いつく
  (イベントは発火しない。EEW は古いものを再生しない)。
- ping/pong と無受信監視で半死接続を検出する。

注意: P2P地震情報の EEW(警報) は内容・配信品質とも無保証で、
仕様書も EEW としての利用を推奨していない。本ブリッジは自動化の
補助であり、身を守る判断は緊急速報メール等の公式警報によること。
"""
from __future__ import annotations

import hashlib
import json
import logging
import os
import queue
import random
import sys
import threading
import time
import urllib.request
from collections import OrderedDict
from datetime import datetime

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from ha_events import HaEventFirer          # noqa: E402
from mqtt_client import MqttPublisher       # noqa: E402
from p2p import JST, enrich_eew, enrich_quake, enrich_tsunami, parse_time  # noqa: E402
from ws_client import WsClosed, WsConnection  # noqa: E402

log = logging.getLogger("p2pquake")

PROD_WS = "wss://api.p2pquake.net/v2/ws"
SANDBOX_WS = "wss://api-realtime-sandbox.p2pquake.net/v2/ws"
PROD_HISTORY = "https://api.p2pquake.net/v2/history"
SANDBOX_HISTORY = "https://api-v2-sandbox.p2pquake.net/v2/history"

DEFAULTS = {
    "sandbox": False,
    "home_pref": "静岡県",
    "home_keywords": ["浜松", "静岡"],
    "eew_active_seconds": 180,
    "history_catchup": True,
    "userquake_min_confidence": 0.9,
    "mqtt_host": "",
    "mqtt_port": 8883,
    "mqtt_tls": True,
    "mqtt_tls_ca": "",
    "mqtt_username": "",
    "mqtt_password": "",
    "mqtt_discovery_prefix": "homeassistant",
    "base_topic": "p2pquake",
    "log_level": "info",
}


def load_options() -> dict:
    opts = dict(DEFAULTS)
    for path in (os.environ.get("P2P_OPTIONS"), "/data/options.json"):
        if path and os.path.exists(path):
            with open(path, encoding="utf-8") as f:
                opts.update(json.load(f))
            break
    return opts


class State:
    def __init__(self):
        self.lock = threading.Lock()
        self.seen: OrderedDict[str, None] = OrderedDict()
        self.eew_active = False
        self.eew_last_at = 0.0       # monotonic
        self.eew_info: dict | None = None
        self.quake_info: dict | None = None
        self.quake_msg_time: datetime | None = None
        self.tsunami_info: dict | None = None
        self.tsunami_msg_time: datetime | None = None
        self.connected = False
        self.reconnects = 0
        self.last_message_at: str | None = None
        self.messages = 0

    def mark_seen(self, msg_id) -> bool:
        """初めて見る id なら True (重複配信の除去)。"""
        if not msg_id:
            return True
        with self.lock:
            if msg_id in self.seen:
                return False
            self.seen[msg_id] = None
            while len(self.seen) > 1024:
                self.seen.popitem(last=False)
            return True


class Bridge:
    def __init__(self, opts: dict):
        self.opts = opts
        self.sandbox = bool(opts["sandbox"])
        self.ws_url = os.environ.get("P2P_WS_URL") or (
            SANDBOX_WS if self.sandbox else PROD_WS)
        self.history_url = os.environ.get("P2P_HISTORY_URL") or (
            SANDBOX_HISTORY if self.sandbox else PROD_HISTORY)
        self.home_pref = opts["home_pref"]
        self.keywords = list(opts["home_keywords"] or [])
        self.base = (opts["base_topic"] or "p2pquake").strip("/")
        self.state = State()
        self.firer = HaEventFirer()
        self.event_q: queue.PriorityQueue = queue.PriorityQueue()
        self.mqtt_q: queue.PriorityQueue = queue.PriorityQueue()
        self._seq = 0
        self._seq_lock = threading.Lock()
        self.mqtt: MqttPublisher | None = None
        if opts["mqtt_host"]:
            self.mqtt = MqttPublisher(
                opts["mqtt_host"], int(opts["mqtt_port"]),
                opts["mqtt_username"], opts["mqtt_password"],
                use_tls=bool(opts["mqtt_tls"]), ca_pem=opts["mqtt_tls_ca"],
                will_topic=f"{self.base}/status", will_payload="offline")

    # -- キュー -----------------------------------------------------------
    def _next_seq(self) -> int:
        with self._seq_lock:
            self._seq += 1
            return self._seq

    def fire_event(self, priority: int, event_type: str, data: dict) -> None:
        self.event_q.put((priority, self._next_seq(), event_type, data))

    def mqtt_publish(self, priority: int, topic: str, payload: str,
                     retain: bool = False) -> None:
        if self.mqtt is not None:
            self.mqtt_q.put((priority, self._next_seq(), topic, payload, retain))

    # -- ワーカー ---------------------------------------------------------
    def event_worker(self) -> None:
        while True:
            _, _, event_type, data = self.event_q.get()
            t0 = time.monotonic()
            try:
                self.firer.fire(event_type, data)
                log.debug("event %s fired in %.0f ms", event_type,
                          (time.monotonic() - t0) * 1000)
            except Exception as e:
                log.warning("HA event %s failed: %s", event_type, e)

    def mqtt_worker(self) -> None:
        backoff = 1.0
        while True:
            try:
                self.mqtt.connect()
                backoff = 1.0
                log.info("MQTT connected %s:%s", self.mqtt.host, self.mqtt.port)
                self._publish_discovery()
                self.mqtt.publish(f"{self.base}/status", "online", retain=True)
                self._publish_all_state()
                while True:
                    try:
                        item = self.mqtt_q.get(timeout=20)
                    except queue.Empty:
                        self.mqtt.ping_if_needed()
                        continue
                    _, _, topic, payload, retain = item
                    self.mqtt.publish(topic, payload, retain=retain)
            except Exception as e:
                log.warning("MQTT error: %s (retry in %.0fs)", e, backoff)
                self.mqtt.drop()
                time.sleep(backoff + random.uniform(0, backoff * 0.3))
                backoff = min(backoff * 2, 60)

    def ha_ping_worker(self) -> None:
        while True:
            ok = self.firer.ping()
            log.debug("HA API ping %s", "ok" if ok else "FAILED")
            time.sleep(60)

    def eew_expiry_worker(self) -> None:
        timeout = float(self.opts["eew_active_seconds"] or 0)
        while True:
            time.sleep(5)
            if not timeout:
                continue
            with self.state.lock:
                expired = (self.state.eew_active and
                           time.monotonic() - self.state.eew_last_at > timeout)
                if expired:
                    self.state.eew_active = False
            if expired:
                log.info("EEW active state expired after %.0fs", timeout)
                self._publish_eew_state()

    # -- MQTT discovery / state ------------------------------------------
    def _discovery(self, component: str, obj: str, name: str, **extra) -> tuple[str, str]:
        prefix = (self.opts["mqtt_discovery_prefix"] or "homeassistant").strip("/")
        cfg = {
            "name": name,
            "unique_id": f"p2pquake_{obj}",
            "default_entity_id": f"{component}.p2pquake_{obj}",
            "state_topic": f"{self.base}/{obj}/state",
            "json_attributes_topic": f"{self.base}/{obj}/attributes",
            "availability_topic": f"{self.base}/status",
            "payload_available": "online",
            "payload_not_available": "offline",
            "device": {
                "identifiers": ["p2pquake"],
                "name": "P2P地震情報",
                "manufacturer": "P2PQuake",
                "model": "JSON API v2 WebSocket",
            },
        }
        cfg.update(extra)
        return (f"{prefix}/{component}/p2pquake/{obj}/config",
                json.dumps(cfg, ensure_ascii=False))

    def _publish_discovery(self) -> None:
        items = [
            self._discovery("binary_sensor", "eew", "緊急地震速報(警報)",
                            device_class="safety",
                            payload_on="ON", payload_off="OFF"),
            self._discovery("sensor", "eew_local_scale", "EEW 地元予測震度",
                            icon="mdi:earthquake"),
            self._discovery("sensor", "quake", "最新地震情報",
                            icon="mdi:earthquake"),
            self._discovery("sensor", "tsunami", "津波予報",
                            icon="mdi:tsunami"),
            self._discovery("binary_sensor", "connection", "P2P地震情報 接続",
                            device_class="connectivity",
                            payload_on="ON", payload_off="OFF"),
        ]
        for topic, payload in items:
            self.mqtt.publish(topic, payload, retain=True)

    def _publish_all_state(self) -> None:
        self._publish_eew_state()
        self._publish_quake_state()
        self._publish_tsunami_state()
        self._publish_connection_state()

    def _attrs(self, info: dict | None) -> str:
        data = dict(info or {})
        data["sandbox"] = self.sandbox
        return json.dumps(data, ensure_ascii=False)

    def _publish_eew_state(self) -> None:
        with self.state.lock:
            active, info = self.state.eew_active, self.state.eew_info
        self.mqtt_publish(1, f"{self.base}/eew/state",
                          "ON" if active else "OFF", retain=True)
        self.mqtt_publish(1, f"{self.base}/eew/attributes",
                          self._attrs(info), retain=True)
        scale = (info or {}).get("local_scale_to")
        self.mqtt_publish(1, f"{self.base}/eew_local_scale/state",
                          "" if scale is None else str(scale), retain=True)
        self.mqtt_publish(1, f"{self.base}/eew_local_scale/attributes",
                          self._attrs(info), retain=True)

    def _publish_quake_state(self) -> None:
        with self.state.lock:
            info = self.state.quake_info
        self.mqtt_publish(2, f"{self.base}/quake/state",
                          (info or {}).get("summary", "なし"), retain=True)
        self.mqtt_publish(2, f"{self.base}/quake/attributes",
                          self._attrs(info), retain=True)

    def _publish_tsunami_state(self) -> None:
        with self.state.lock:
            info = self.state.tsunami_info
        state = "なし"
        if info and not info.get("cancelled") and info.get("grade"):
            state = info.get("grade_label") or info["grade"]
        self.mqtt_publish(2, f"{self.base}/tsunami/state", state, retain=True)
        self.mqtt_publish(2, f"{self.base}/tsunami/attributes",
                          self._attrs(info), retain=True)

    def _publish_connection_state(self) -> None:
        with self.state.lock:
            data = {"connected": self.state.connected,
                    "reconnects": self.state.reconnects,
                    "last_message_at": self.state.last_message_at,
                    "messages": self.state.messages,
                    "sandbox": self.sandbox, "ws_url": self.ws_url}
        self.mqtt_publish(2, f"{self.base}/connection/state",
                          "ON" if data["connected"] else "OFF", retain=True)
        self.mqtt_publish(2, f"{self.base}/connection/attributes",
                          json.dumps(data, ensure_ascii=False), retain=True)

    # -- 電文処理 ---------------------------------------------------------
    def handle_message(self, raw: bytes, recv_mono: float) -> None:
        try:
            msg = json.loads(raw)
        except (ValueError, UnicodeDecodeError):
            log.warning("non-JSON frame ignored (%d bytes)", len(raw))
            return
        code = msg.get("code")
        with self.state.lock:
            self.state.messages += 1
            self.state.last_message_at = datetime.now(JST).isoformat()
        if code in (555, 561):      # ピア数・地震感知: 死活確認のみ
            return
        # id が無い電文 (サンドボックス再生で確認) は本文ハッシュで重複除去
        dedupe_key = msg.get("id") or "sha1:" + hashlib.sha1(raw).hexdigest()
        if not self.state.mark_seen(dedupe_key):
            log.debug("duplicate %s (code %s) dropped", dedupe_key, code)
            return
        now = datetime.now(JST)
        if code == 556:
            info = enrich_eew(msg, self.home_pref, now)
            info["sandbox"] = self.sandbox
            info["received_at"] = now.isoformat()
            with self.state.lock:
                self.state.eew_info = info
                self.state.eew_active = not info["cancelled"]
                self.state.eew_last_at = recv_mono
            log.info("EEW %s serial=%s local=%s scale_to=%s arrival_in=%ss "
                     "(dispatch %.0f ms)", info["summary"], info["serial"],
                     info["is_local"], info["local_scale_to"],
                     info["seconds_to_arrival"],
                     (time.monotonic() - recv_mono) * 1000)
            self.fire_event(0, "p2pquake_eew", {**info, "raw": msg})
            self.mqtt_publish(0, f"{self.base}/event/eew",
                              json.dumps({**info, "raw": msg},
                                         ensure_ascii=False))
            self._publish_eew_state()
        elif code == 554:
            data = {"id": msg.get("id"), "type": msg.get("type"),
                    "sandbox": self.sandbox, "received_at": now.isoformat()}
            log.info("EEW detection: %s", msg.get("type"))
            self.fire_event(0, "p2pquake_eew_detection", data)
            self.mqtt_publish(0, f"{self.base}/event/eew_detection",
                              json.dumps(data, ensure_ascii=False))
        elif code == 551:
            info = enrich_quake(msg, self.home_pref, self.keywords)
            info["sandbox"] = self.sandbox
            info["received_at"] = now.isoformat()
            with self.state.lock:
                self.state.quake_info = info
                self.state.quake_msg_time = parse_time(msg.get("time"))
            log.info("Quake %s (%s)", info["summary"], info["issue_type_label"])
            self.fire_event(1, "p2pquake_quake", info)
            self.mqtt_publish(1, f"{self.base}/event/quake",
                              json.dumps({**info, "raw": msg},
                                         ensure_ascii=False))
            self._publish_quake_state()
        elif code == 552:
            info = enrich_tsunami(msg, self.keywords)
            info["sandbox"] = self.sandbox
            info["received_at"] = now.isoformat()
            with self.state.lock:
                self.state.tsunami_info = info
                self.state.tsunami_msg_time = parse_time(msg.get("time"))
            log.info("Tsunami %s", info["summary"])
            self.fire_event(1, "p2pquake_tsunami", info)
            self.mqtt_publish(1, f"{self.base}/event/tsunami",
                              json.dumps({**info, "raw": msg},
                                         ensure_ascii=False))
            self._publish_tsunami_state()
        elif code == 9611:
            conf = msg.get("confidence") or 0
            if conf >= float(self.opts["userquake_min_confidence"] or 0):
                data = {"id": msg.get("id"), "count": msg.get("count"),
                        "confidence": conf,
                        "started_at": msg.get("started_at"),
                        "sandbox": self.sandbox,
                        "received_at": now.isoformat()}
                log.info("Userquake evaluation count=%s confidence=%s",
                         data["count"], conf)
                self.fire_event(2, "p2pquake_userquake_evaluation", data)
        else:
            log.debug("unknown code %s ignored", code)

    # -- 追いつき (状態のみ) ----------------------------------------------
    def catchup(self) -> None:
        if not self.opts["history_catchup"]:
            return
        try:
            url = f"{self.history_url}?codes=551&codes=552&limit=20"
            req = urllib.request.Request(
                url, headers={"User-Agent": "ha-p2pquake"})
            with urllib.request.urlopen(req, timeout=10) as resp:
                items = json.load(resp)
        except Exception as e:
            log.warning("history catchup failed: %s", e)
            return
        now = datetime.now(JST)
        for msg in items:  # 新しい順。各種別で最初に見たものが最新
            code = msg.get("code")
            msg_time = parse_time(msg.get("time"))
            if code == 551:
                with self.state.lock:
                    if self.state.quake_msg_time and msg_time and \
                            msg_time <= self.state.quake_msg_time:
                        continue
                    info = enrich_quake(msg, self.home_pref, self.keywords)
                    info.update(sandbox=self.sandbox, catchup=True,
                                received_at=now.isoformat())
                    self.state.quake_info = info
                    self.state.quake_msg_time = msg_time
                self.state.mark_seen(msg.get("id"))
                self._publish_quake_state()
                log.info("catchup quake state: %s", info["summary"])
            elif code == 552:
                with self.state.lock:
                    if self.state.tsunami_msg_time and msg_time and \
                            msg_time <= self.state.tsunami_msg_time:
                        continue
                    info = enrich_tsunami(msg, self.keywords)
                    info.update(sandbox=self.sandbox, catchup=True,
                                received_at=now.isoformat())
                    self.state.tsunami_info = info
                    self.state.tsunami_msg_time = msg_time
                self.state.mark_seen(msg.get("id"))
                self._publish_tsunami_state()
                log.info("catchup tsunami state: %s", info["summary"])

    # -- WebSocket ループ ---------------------------------------------------
    def ws_loop(self) -> None:
        backoff = 1.0
        while True:
            conn = WsConnection(self.ws_url, user_agent="ha-p2pquake/0.1.0")
            started = time.monotonic()
            try:
                conn.connect()
                lived = time.monotonic()
                with self.state.lock:
                    self.state.connected = True
                log.info("WebSocket connected: %s%s", self.ws_url,
                         " (sandbox)" if self.sandbox else "")
                self._publish_connection_state()
                threading.Thread(target=self.catchup, daemon=True).start()
                last_ping = time.monotonic()
                while True:
                    raw = conn.read_message(timeout=5)
                    now = time.monotonic()
                    if raw is not None:
                        self.handle_message(raw, now)
                    if now - last_ping >= 30:
                        conn.send_ping()
                        last_ping = now
                    if now - conn.last_frame_at > 100:
                        raise WsClosed("no frame/pong for 100s (half-dead?)")
            except Exception as e:
                lived_for = time.monotonic() - started
                log.warning("WebSocket disconnected after %.0fs: %s",
                            lived_for, e)
                # 長く生きていた接続の切断 (強制切断・瞬断) は即再接続。
                # 接続直後の失敗が続く場合だけ指数バックオフで間引く
                # (接続数制限 2/IP やレート制限を踏まないため)。
                if lived_for >= 60:
                    backoff = 1.0
                wait = backoff + random.uniform(0, backoff * 0.3)
                backoff = min(backoff * 2, 30)
            finally:
                conn.close()
                with self.state.lock:
                    if self.state.connected:
                        self.state.reconnects += 1
                    self.state.connected = False
                self._publish_connection_state()
            log.info("reconnecting in %.1fs", wait)
            time.sleep(wait)

    def run(self) -> None:
        log.info("SUPERVISOR_TOKEN %s; HA API ping %s",
                 "present" if self.firer.token else "MISSING",
                 "ok" if self.firer.ping() else "FAILED")
        threading.Thread(target=self.event_worker, daemon=True).start()
        threading.Thread(target=self.ha_ping_worker, daemon=True).start()
        threading.Thread(target=self.eew_expiry_worker, daemon=True).start()
        if self.mqtt is not None:
            threading.Thread(target=self.mqtt_worker, daemon=True).start()
        else:
            log.info("MQTT disabled (mqtt_host empty); HA events only")
        self.ws_loop()


def main() -> None:
    opts = load_options()
    logging.basicConfig(
        level=getattr(logging, str(opts["log_level"]).upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    log.info("ha-p2pquake starting (sandbox=%s, home_pref=%s)",
             opts["sandbox"], opts["home_pref"])
    Bridge(opts).run()


if __name__ == "__main__":
    main()
