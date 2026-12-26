"""Distributed node with Lamport and Vector clocks (Parts 1 & 2)."""
import json
import os
import threading
import time
import urllib.request
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]
PEERS = [p.strip() for p in os.environ.get("PEERS", "").split(",") if p.strip()]


def _peer_key(peer):
    return peer.split(":", 1)[0]


class NodeState:
    def __init__(self):
        self.lock = threading.Lock()
        self.lamport = 0
        self.vc = {NODE_ID: 0}
        for peer in PEERS:
            self.vc.setdefault(_peer_key(peer), 0)
        self.messages = []
        self.seen_ids = set()

    def _ensure_keys(self, remote_vc, sender_id=None):
        if sender_id:
            self.vc.setdefault(sender_id, 0)
        for k, v in (remote_vc or {}).items():
            self.vc.setdefault(k, 0)
            if int(v) > self.vc[k]:
                self.vc[k] = int(v)

    def create_and_append_local(self, text):
        with self.lock:
            self.lamport += 1
            self.vc.setdefault(NODE_ID, 0)
            self.vc[NODE_ID] += 1
            vc_snapshot = dict(self.vc)

            msg = {
                "id": str(uuid.uuid4()),
                "text": text,
                "from": NODE_ID,
                "lamport": self.lamport,
                "vc": vc_snapshot,
            }
            self.seen_ids.add(msg["id"])
            self.messages.append({
                "text": msg["text"],
                "from": msg["from"],
                "lamport": msg["lamport"],
                "vc": dict(vc_snapshot),
            })
            return msg

    def receive_remote(self, msg):
        with self.lock:
            msg_id = msg["id"]
            if msg_id in self.seen_ids:
                return
            self.seen_ids.add(msg_id)

            remote_lamport = int(msg["lamport"])
            self.lamport = max(self.lamport, remote_lamport) + 1

            self._ensure_keys(msg.get("vc"), sender_id=msg.get("from"))
            self.vc.setdefault(NODE_ID, 0)
            self.vc[NODE_ID] += 1

            msg_vc = {k: int(v) for k, v in (msg.get("vc") or {}).items()}
            self.messages.append({
                "text": msg["text"],
                "from": msg["from"],
                "lamport": remote_lamport,
                "vc": msg_vc,
            })

    def get_log(self):
        with self.lock:
            return {
                "messages": [
                    {
                        "text": m["text"],
                        "from": m["from"],
                        "lamport": m["lamport"],
                        "vc": dict(m["vc"]),
                    }
                    for m in self.messages
                ]
            }


STATE = NodeState()


def send_to_peer(peer, msg):
    url = f"http://{peer}/internal/msg"
    payload = json.dumps(msg).encode()
    while True:
        try:
            req = urllib.request.Request(
                url,
                data=payload,
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=1.0) as resp:
                if 200 <= resp.status < 300:
                    return
        except Exception:
            time.sleep(0.2)


def broadcast_message(msg):
    for peer in PEERS:
        threading.Thread(target=send_to_peer, args=(peer, msg), daemon=True).start()


class Handler(BaseHTTPRequestHandler):
    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        length = int(self.headers.get("Content-Length", 0))
        if length <= 0:
            return {}
        raw = self.rfile.read(length)
        return json.loads(raw.decode() or "{}")

    def do_GET(self):
        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})
        if self.path == "/log":
            return self.reply(200, STATE.get_log())
        self.reply(404, {"error": "not found"})

    def do_POST(self):
        if self.path == "/say":
            data = self.body()
            text = data.get("text", "")
            msg = STATE.create_and_append_local(text)
            broadcast_message(msg)
            return self.reply(200, {"ok": True})
        if self.path == "/internal/msg":
            data = self.body()
            STATE.receive_remote(data)
            return self.reply(200, {"ok": True})
        self.reply(404, {"error": "not found"})

    def do_PUT(self):
        self.reply(404, {"error": "not found"})

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
