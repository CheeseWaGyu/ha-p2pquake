"""サンドボックス実接続テスト (手動実行用、約95秒)。

偽 HA API サーバーを立て、sandbox 電文がイベント化されること、
history 追いつき、ping/pong 生存を確認する。
"""
import json, os, sys, threading, time
from http.server import BaseHTTPRequestHandler, HTTPServer

events = []
class H(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200); self.end_headers()
        self.wfile.write(b'{"message":"ok"}')
    def do_POST(self):
        n = int(self.headers.get("Content-Length", 0))
        body = json.loads(self.rfile.read(n))
        events.append((self.path, body))
        print("EVENT", self.path,
              json.dumps(body, ensure_ascii=False)[:500], flush=True)
        self.send_response(200); self.end_headers()
        self.wfile.write(b'{"message":"ok"}')
    def log_message(self, *a):
        pass

srv = HTTPServer(("127.0.0.1", 0), H)
threading.Thread(target=srv.serve_forever, daemon=True).start()
os.environ["P2P_HA_API_BASE"] = f"http://127.0.0.1:{srv.server_port}/api"
os.environ["SUPERVISOR_TOKEN"] = "test"

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "p2pquake", "app"))
import logging
logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s %(levelname)s %(message)s")
from main import Bridge, DEFAULTS

opts = dict(DEFAULTS)
opts["sandbox"] = True
opts["mqtt_host"] = ""
b = Bridge(opts)
threading.Thread(target=b.event_worker, daemon=True).start()
threading.Thread(target=b.ha_ping_worker, daemon=True).start()
threading.Thread(target=b.ws_loop, daemon=True).start()
time.sleep(95)
print("STATE connected=", b.state.connected, "messages=", b.state.messages,
      "reconnects=", b.state.reconnects)
print("quake:", (b.state.quake_info or {}).get("summary"))
print("tsunami:", (b.state.tsunami_info or {}).get("summary"))
print("events:", [(p, d.get("code"), d.get("summary")) for p, d in events])
