"""Distributed node: Lamport clock, vector clock, causal delivery, replicated KV store."""
import json
import os
import threading
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]
PEERS = [p.strip() for p in os.environ.get("PEERS", "").split(",") if p.strip()]

SYNC_INTERVAL = 0.3   # how often the full state is re-sent (repairs losses after a partition)
NET_TIMEOUT = 0.5     # cut links swallow packets, so every request needs a timeout


def covers(context, dot):
    """Has a writer with this context already seen the write `dot` = [node, counter]?"""
    node, counter = dot
    return context.get(node, 0) >= counter


class State:
    """Everything here is protected by self.lock. No network I/O under the lock."""

    def __init__(self):
        self.lock = threading.Lock()
        self.lamport = 0
        # Node vector clock: +1 on every message send AND receive.
        self.vc = {}
        # Causal delivery uses its own counters: how many messages of each sender
        # are delivered. self.vc cannot do this, its components also count receives.
        self.delivered = {}
        self.messages = []   # delivered messages, in delivery order
        self.pending = {}    # (sender, seq) -> message waiting for its dependencies
        # KV store: every version has a dot (unique write id) and the client's context.
        self.kv = {}         # key -> list of {"value", "dot", "context"}
        self.kv_counter = 0

    # ---------- messages ----------

    def say(self, text):
        with self.lock:
            self.lamport += 1
            self.vc[NODE_ID] = self.vc.get(NODE_ID, 0) + 1
            deps = dict(self.delivered)   # everything this message happened after
            seq = self.delivered.get(NODE_ID, 0) + 1
            self.delivered[NODE_ID] = seq
            self.messages.append({"from": NODE_ID, "seq": seq, "deps": deps, "text": text,
                                  "lamport": self.lamport, "vc": dict(self.vc)})

    def _ready(self, msg):
        sender = msg["from"]
        if msg["seq"] != self.delivered.get(sender, 0) + 1:
            return False   # an earlier message of this sender is missing
        return all(self.delivered.get(node, 0) >= count
                   for node, count in msg["deps"].items() if node != sender)

    def _deliver(self, msg):
        for node, count in msg["vc"].items():
            self.vc[node] = max(self.vc.get(node, 0), count)
        self.vc[NODE_ID] = self.vc.get(NODE_ID, 0) + 1
        self.lamport = max(self.lamport, msg["lamport"]) + 1
        self.delivered[msg["from"]] = msg["seq"]
        self.messages.append(msg)   # keeps the sender's lamport and vc

    def _receive_messages(self, messages):
        for msg in messages:
            if msg["seq"] > self.delivered.get(msg["from"], 0):
                self.pending[(msg["from"], msg["seq"])] = msg
        progress = True
        while progress:
            progress = False
            for key, msg in list(self.pending.items()):
                if self._ready(msg):
                    del self.pending[key]
                    self._deliver(msg)
                    progress = True

    def log(self):
        with self.lock:
            return [{k: m[k] for k in ("text", "from", "lamport", "vc")} for m in self.messages]

    # ---------- KV store (dotted version vectors) ----------

    def put(self, key, value, context):
        with self.lock:
            self.kv_counter = max(self.kv_counter, context.get(NODE_ID, 0)) + 1
            self._add_version(key, {"value": value, "dot": [NODE_ID, self.kv_counter],
                                    "context": dict(context)})

    def _add_version(self, key, new):
        versions = self.kv.get(key, [])
        # Already known, or already replaced by a newer write.
        if any(v["dot"] == new["dot"] or covers(v["context"], new["dot"]) for v in versions):
            return
        # Drop only what the writer of `new` has seen; the rest is concurrent.
        self.kv[key] = [v for v in versions if not covers(new["context"], v["dot"])] + [new]

    def get(self, key):
        with self.lock:
            result = []
            for v in self.kv.get(key, []):
                node, counter = v["dot"]
                vc = dict(v["context"])
                vc[node] = max(vc.get(node, 0), counter)
                result.append({"value": v["value"], "vc": vc})
            return result

    # ---------- replication ----------

    def export(self):
        with self.lock:
            # Stored messages and versions are never modified, so shallow copies are enough.
            # Only our own messages: relaying others' would hand a question to a node
            # that is cut off from its author, and part 3 expects that node to wait.
            return {"messages": [m for m in self.messages if m["from"] == NODE_ID],
                    "kv": {key: list(versions) for key, versions in self.kv.items()}}

    def merge(self, data):
        with self.lock:
            self._receive_messages(data["messages"])
            for key, versions in data["kv"].items():
                for version in versions:
                    self._add_version(key, version)


STATE = State()
WAKE = {peer: threading.Event() for peer in PEERS}


def replicate(peer):
    """One thread per peer: a dead link delays only its own thread."""
    while True:
        WAKE[peer].wait(SYNC_INTERVAL)
        WAKE[peer].clear()
        data = STATE.export()
        if not data["messages"] and not data["kv"]:
            continue
        request = urllib.request.Request(f"http://{peer}/internal/sync", json.dumps(data).encode(),
                                         {"Content-Type": "application/json"}, method="POST")
        try:
            with urllib.request.urlopen(request, timeout=NET_TIMEOUT):
                pass
        except Exception:
            pass   # the next round sends everything again


def replicate_now():
    for event in WAKE.values():
        event.set()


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
        return json.loads(self.rfile.read(length) or b"{}")

    def do_GET(self):
        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})
        if self.path == "/log":
            return self.reply(200, {"messages": STATE.log()})
        if self.path.startswith("/kv/"):
            return self.reply(200, {"versions": STATE.get(self.path[len("/kv/"):])})
        self.reply(404, {"error": "not found"})

    def do_POST(self):
        if self.path == "/say":
            STATE.say(self.body().get("text", ""))
            replicate_now()
            return self.reply(200, {"ok": True})
        if self.path == "/internal/sync":
            STATE.merge(self.body())
            return self.reply(200, {"ok": True})
        self.reply(404, {"error": "not found"})

    def do_PUT(self):
        if self.path.startswith("/kv/"):
            data = self.body()
            STATE.put(self.path[len("/kv/"):], data.get("value"), data.get("context") or {})
            replicate_now()
            return self.reply(200, {"ok": True})
        self.reply(404, {"error": "not found"})

    def log_message(self, *args):
        pass


class Server(ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 128


if __name__ == "__main__":
    for peer in PEERS:
        threading.Thread(target=replicate, args=(peer,), daemon=True).start()
    Server(("0.0.0.0", 8000), Handler).serve_forever()
