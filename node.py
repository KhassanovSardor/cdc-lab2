"""Distributed node with Lamport clocks, Vector clocks, Causal delivery, and KV store."""
import json
import os
import queue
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


class ReusableThreadingHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 128


class NodeState:
    def __init__(self):
        self.lock = threading.Lock()
        self.lamport = 0
        self.vc = {NODE_ID: 0}
        self.causal_vc = {NODE_ID: 0}
        for peer in PEERS:
            pk = _peer_key(peer)
            self.vc.setdefault(pk, 0)
            self.causal_vc.setdefault(pk, 0)
        self.messages = []
        self.delivered_ids = set()
        self.pending = []
        self.all_local_and_delivered_msgs = []
        self.kv = {}
        self.seen_kv_ids = set()
        self.all_kv_events = []

    def _register_keys(self, msg_vc, sender_id=None):
        if sender_id:
            self.vc.setdefault(sender_id, 0)
            self.causal_vc.setdefault(sender_id, 0)
        for k in (msg_vc or {}):
            self.vc.setdefault(k, 0)
            self.causal_vc.setdefault(k, 0)

    def _can_deliver_locked(self, msg):
        if msg.get("id") in self.delivered_ids:
            return False
        sender = msg["from"]
        msg_vc = {k: int(v) for k, v in (msg.get("vc") or {}).items()}
        self._register_keys(msg_vc, sender_id=sender)

        sender_val = msg_vc.get(sender, 0)
        expected_sender_val = self.causal_vc.get(sender, 0) + 1
        if sender_val != expected_sender_val:
            return False

        for k, v in msg_vc.items():
            if k == sender:
                continue
            if int(v) > self.causal_vc.get(k, 0):
                return False

        return True

    def _deliver_locked(self, msg):
        msg_id = msg.get("id")
        if msg_id in self.delivered_ids:
            return
        if msg_id:
            self.delivered_ids.add(msg_id)

        sender = msg["from"]
        msg_vc = {k: int(v) for k, v in (msg.get("vc") or {}).items()}
        self._register_keys(msg_vc, sender_id=sender)

        for k, v in msg_vc.items():
            if v > self.causal_vc.get(k, 0):
                self.causal_vc[k] = v
        if sender in msg_vc:
            self.causal_vc[sender] = max(self.causal_vc.get(sender, 0), msg_vc[sender])

        for k, v in msg_vc.items():
            if v > self.vc.get(k, 0):
                self.vc[k] = v
        if sender != NODE_ID:
            self.vc[NODE_ID] = self.vc.get(NODE_ID, 0) + 1

        remote_lamport = int(msg["lamport"])
        self.lamport = max(self.lamport, remote_lamport) + 1

        entry = {
            "id": msg_id,
            "text": msg["text"],
            "from": sender,
            "lamport": remote_lamport,
            "vc": dict(msg_vc),
        }
        self.messages.append(entry)
        self.all_local_and_delivered_msgs.append(dict(entry))

    def _drain_pending_locked(self):
        progressed = True
        while progressed:
            progressed = False
            remaining = []
            for msg in self.pending:
                if msg.get("id") in self.delivered_ids:
                    continue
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
            self.causal_vc[NODE_ID] = self.causal_vc.get(NODE_ID, 0) + 1
            vc_snapshot = dict(self.causal_vc)

            msg = {
                "id": str(uuid.uuid4()),
                "text": text,
                "from": NODE_ID,
                "lamport": self.lamport,
                "vc": vc_snapshot,
            }
            self.delivered_ids.add(msg["id"])
            entry = {
                "id": msg["id"],
                "text": msg["text"],
                "from": msg["from"],
                "lamport": msg["lamport"],
                "vc": dict(vc_snapshot),
            }
            self.messages.append(entry)
            self.all_local_and_delivered_msgs.append(dict(entry))
            return msg

    def receive_remote(self, msg):
        with self.lock:
            msg_id = msg.get("id")
            if msg_id and msg_id in self.delivered_ids:
                return

            if self._can_deliver_locked(msg):
                self._deliver_locked(msg)
                self._drain_pending_locked()
            elif not any(p.get("id") == msg_id for p in self.pending):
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

    def snapshot_gossip_items(self):
        with self.lock:
            msgs = [dict(m) for m in self.all_local_and_delivered_msgs if m.get("id")]
            kvs = [dict(e) for e in self.all_kv_events if e.get("id")]
            return msgs, kvs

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
            self.all_kv_events.append(dict(event))
            return event

    def receive_kv(self, event):
        with self.lock:
            ev_id = event.get("id")
            if ev_id and ev_id in self.seen_kv_ids:
                return
            if ev_id:
                self.seen_kv_ids.add(ev_id)
                self.all_kv_events.append(dict(event))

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
PEER_QUEUES = {peer: queue.Queue() for peer in PEERS}


def _try_post(peer, path, payload_obj, timeout=0.4):
    url = f"http://{peer}{path}"
    payload = json.dumps(payload_obj).encode()
    req = urllib.request.Request(
        url,
        data=payload,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return 200 <= resp.status < 300


def _peer_worker(peer, q):
    while True:
        path, payload_obj = q.get()
        try:
            if not _try_post(peer, path, payload_obj, timeout=0.4):
                time.sleep(0.05)
                q.put((path, payload_obj))
        except Exception:
            time.sleep(0.05)
            q.put((path, payload_obj))
        finally:
            q.task_done()


def _anti_entropy_loop():
    while True:
        time.sleep(1.0)
        msgs, kvs = STATE.snapshot_gossip_items()
        for q in PEER_QUEUES.values():
            if q.qsize() < 16:
                for m in msgs:
                    q.put(("/internal/msg", m))
                for e in kvs:
                    q.put(("/internal/kv", e))


for _peer, _q in PEER_QUEUES.items():
    threading.Thread(target=_peer_worker, args=(_peer, _q), daemon=True).start()

threading.Thread(target=_anti_entropy_loop, daemon=True).start()


def enqueue_to_peers(path, payload_obj):
    for q in PEER_QUEUES.values():
        q.put((path, payload_obj))


def broadcast_message(msg):
    enqueue_to_peers("/internal/msg", msg)


def broadcast_kv(event):
    enqueue_to_peers("/internal/kv", event)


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
    ReusableThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
