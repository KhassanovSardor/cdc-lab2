"""Distributed node with Lamport clocks, Vector clocks, Causal delivery, and KV store."""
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


def _vc_dominates_or_equal(vc_a, vc_b):
    """Return True if vc_a >= vc_b for all keys."""
    keys = set(vc_a.keys()) | set(vc_b.keys())
    return all(int(vc_a.get(k, 0)) >= int(vc_b.get(k, 0)) for k in keys)


class NodeState:
    def __init__(self):
        self.lock = threading.Lock()
        self.lamport = 0
        self.vc = {NODE_ID: 0}
        for peer in PEERS:
            self.vc.setdefault(_peer_key(peer), 0)
        self.messages = []
        self.seen_ids = set()
        self.pending = []
        self.kv = {}
        self.seen_kv_ids = set()

    def _register_keys(self, msg_vc, sender_id=None):
        if sender_id:
            self.vc.setdefault(sender_id, 0)
        for k in (msg_vc or {}):
            self.vc.setdefault(k, 0)

    def _can_deliver_locked(self, msg):
        sender = msg["from"]
        msg_vc = {k: int(v) for k, v in (msg.get("vc") or {}).items()}
        self._register_keys(msg_vc, sender_id=sender)

        sender_clock = msg_vc.get(sender, 0)
        local_sender_clock = self.vc.get(sender, 0)
        if sender_clock <= local_sender_clock:
            return False

        for k, v in msg_vc.items():
            if k == sender:
                continue
            if int(v) > self.vc.get(k, 0):
                return False

        return True

    def _deliver_locked(self, msg):
        msg_vc = {k: int(v) for k, v in (msg.get("vc") or {}).items()}
        self._register_keys(msg_vc, sender_id=msg.get("from"))

        for k, v in msg_vc.items():
            if v > self.vc.get(k, 0):
                self.vc[k] = v
        self.vc[NODE_ID] = self.vc.get(NODE_ID, 0) + 1

        remote_lamport = int(msg["lamport"])
        self.lamport = max(self.lamport, remote_lamport) + 1

        self.messages.append({
            "text": msg["text"],
            "from": msg["from"],
            "lamport": remote_lamport,
            "vc": dict(msg_vc),
        })

    def _drain_pending_locked(self):
        progressed = True
        while progressed:
            progressed = False
            remaining = []
            for msg in self.pending:
                if self._can_deliver_locked(msg):
                    self._deliver_locked(msg)
                    progressed = True
                else:
                    remaining.append(msg)
            self.pending = remaining

    def create_and_append_local(self, text):
        with self.lock:
            self.lamport += 1
            self.vc[NODE_ID] = self.vc.get(NODE_ID, 0) + 1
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

            if self._can_deliver_locked(msg):
                self._deliver_locked(msg)
                self._drain_pending_locked()
            else:
                self.pending.append(msg)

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

    def _apply_kv_version_locked(self, key, value, ver_vc):
        clean_vc = {k: int(v) for k, v in (ver_vc or {}).items() if int(v) > 0}
        existing = self.kv.get(key, [])

        for item in existing:
            if _vc_dominates_or_equal(item["vc"], clean_vc):
                return

        kept = [item for item in existing if not _vc_dominates_or_equal(clean_vc, item["vc"])]
        kept.append({"value": value, "vc": clean_vc})
        self.kv[key] = kept

    def put_kv(self, key, value, context):
        with self.lock:
            self.lamport += 1
            ctx = {k: int(v) for k, v in (context or {}).items() if int(v) > 0}
            new_vc = dict(ctx)
            next_seq = max(int(self.vc.get(NODE_ID, 0)), int(new_vc.get(NODE_ID, 0))) + 1
            self.vc[NODE_ID] = next_seq
            new_vc[NODE_ID] = next_seq

            self._apply_kv_version_locked(key, value, new_vc)

            event = {
                "id": str(uuid.uuid4()),
                "key": key,
                "value": value,
                "vc": new_vc,
            }
            self.seen_kv_ids.add(event["id"])
            return event

    def receive_kv(self, event):
        with self.lock:
            ev_id = event.get("id")
            if ev_id in self.seen_kv_ids:
                return
            if ev_id:
                self.seen_kv_ids.add(ev_id)

            ev_vc = {k: int(v) for k, v in (event.get("vc") or {}).items()}
            self.lamport = max(self.lamport, max(ev_vc.values(), default=0)) + 1
            for k, v in ev_vc.items():
                if int(v) > self.vc.get(k, 0):
                    self.vc[k] = int(v)

            self._apply_kv_version_locked(event["key"], event["value"], ev_vc)

    def get_kv(self, key):
        with self.lock:
            versions = self.kv.get(key, [])
            return {
                "versions": [
                    {"value": v["value"], "vc": dict(v["vc"])}
                    for v in versions
                ]
            }


STATE = NodeState()


def send_to_peer(peer, path, payload_obj):
    url = f"http://{peer}{path}"
    payload = json.dumps(payload_obj).encode()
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
        threading.Thread(target=send_to_peer, args=(peer, "/internal/msg", msg), daemon=True).start()


def broadcast_kv(event):
    for peer in PEERS:
        threading.Thread(target=send_to_peer, args=(peer, "/internal/kv", event), daemon=True).start()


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
        if self.path.startswith("/kv/"):
            key = self.path[len("/kv/"):]
            return self.reply(200, STATE.get_kv(key))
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
        if self.path == "/internal/kv":
            data = self.body()
            STATE.receive_kv(data)
            return self.reply(200, {"ok": True})
        self.reply(404, {"error": "not found"})

    def do_PUT(self):
        if self.path.startswith("/kv/"):
            key = self.path[len("/kv/"):]
            data = self.body()
            event = STATE.put_kv(key, data.get("value"), data.get("context") or {})
            broadcast_kv(event)
            return self.reply(200, {"ok": True})
        self.reply(404, {"error": "not found"})

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
