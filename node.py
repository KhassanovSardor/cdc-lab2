"""Distributed node: Lamport clock, vector clock, causal delivery, replicated KV store, snapshots."""
import json
import os
import threading
import uuid
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]
PEERS = [p.strip() for p in os.environ.get("PEERS", "").split(",") if p.strip()]
PEER_IDS = {peer.split(":", 1)[0]: peer for peer in PEERS}   # "node-b" -> "node-b:8000"
START_BALANCE = 1000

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
        # Money and snapshots. Transfers and markers to one peer share one numbered
        # outbox, so every channel is FIFO and applied exactly once (Chandy-Lamport needs both).
        self.balance = START_BALANCE
        self.outbox = {node: [] for node in PEER_IDS}    # not yet acknowledged
        self.sent = {node: 0 for node in PEER_IDS}       # last number used per peer
        self.received = {node: 0 for node in PEER_IDS}   # last number applied per peer
        self.snapshots = {}  # id -> {"balance", "open": channels awaiting a marker, "in_flight"}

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

    # ---------- money and snapshots ----------

    def _send(self, target, item):
        self.sent[target] += 1
        self.outbox[target].append({"seq": self.sent[target], **item})

    def transfer(self, target, amount):
        with self.lock:
            self.balance -= amount
            self._send(target, {"amount": amount})

    def get_balance(self):
        with self.lock:
            return self.balance

    def _start_snapshot(self, sid):
        """Record our balance and send markers, atomically with respect to transfers."""
        self.snapshots[sid] = {"balance": self.balance, "open": set(PEER_IDS),
                               "in_flight": {node: [] for node in [NODE_ID, *PEER_IDS]}}
        for target in PEER_IDS:
            self._send(target, {"marker": sid})

    def start_snapshot(self, sid):
        with self.lock:
            if sid not in self.snapshots:
                self._start_snapshot(sid)

    def _receive_channel(self, sender, items):
        """Apply the sender's items strictly in order. Returns True if markers were queued."""
        new_snapshot = False
        for item in items:
            if item["seq"] != self.received[sender] + 1:
                continue   # already applied (a retry)
            self.received[sender] = item["seq"]
            if "marker" in item:
                sid = item["marker"]
                if sid not in self.snapshots:
                    self._start_snapshot(sid)
                    new_snapshot = True
                self.snapshots[sid]["open"].discard(sender)
            else:
                for snapshot in self.snapshots.values():
                    if sender in snapshot["open"]:
                        snapshot["in_flight"][sender].append(item["amount"])
                self.balance += item["amount"]
        return new_snapshot

    def get_snapshot(self, sid):
        with self.lock:
            snapshot = self.snapshots.get(sid)
            if snapshot is None:
                return None
            return {"done": not snapshot["open"], "balance": snapshot["balance"],
                    "in_flight": {node: list(a) for node, a in snapshot["in_flight"].items()}}

    # ---------- replication ----------

    def export(self, target):
        with self.lock:
            # Stored messages and versions are never modified, so shallow copies are enough.
            # Only our own messages: relaying others' would hand a question to a node
            # that is cut off from its author, and part 3 expects that node to wait.
            return {"from": NODE_ID, "channel": list(self.outbox[target]),
                    "messages": [m for m in self.messages if m["from"] == NODE_ID],
                    "kv": {key: list(versions) for key, versions in self.kv.items()}}

    def merge(self, data):
        with self.lock:
            self._receive_messages(data["messages"])
            for key, versions in data["kv"].items():
                for version in versions:
                    self._add_version(key, version)
            sender = data["from"]
            new_snapshot = self._receive_channel(sender, data["channel"])
            return self.received[sender], new_snapshot

    def acknowledge(self, target, seq):
        with self.lock:
            self.outbox[target] = [item for item in self.outbox[target] if item["seq"] > seq]


STATE = State()
WAKE = {peer: threading.Event() for peer in PEERS}


def replicate(peer):
    """One thread per peer: a dead link delays only its own thread."""
    while True:
        WAKE[peer].wait(SYNC_INTERVAL)
        WAKE[peer].clear()
        target = peer.split(":", 1)[0]
        data = STATE.export(target)
        if not data["messages"] and not data["kv"] and not data["channel"]:
            continue
        request = urllib.request.Request(f"http://{peer}/internal/sync", json.dumps(data).encode(),
                                         {"Content-Type": "application/json"}, method="POST")
        try:
            with urllib.request.urlopen(request, timeout=NET_TIMEOUT) as response:
                STATE.acknowledge(target, json.load(response)["ack"])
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
        if self.path == "/balance":
            return self.reply(200, {"balance": STATE.get_balance()})
        if self.path.startswith("/snapshot/"):
            snapshot = STATE.get_snapshot(self.path[len("/snapshot/"):])
            if snapshot is not None:
                return self.reply(200, snapshot)
        self.reply(404, {"error": "not found"})

    def do_POST(self):
        if self.path == "/say":
            STATE.say(self.body().get("text", ""))
            replicate_now()
            return self.reply(200, {"ok": True})
        if self.path == "/internal/sync":
            ack, new_snapshot = STATE.merge(self.body())
            if new_snapshot:
                replicate_now()   # pass the markers on without waiting
            return self.reply(200, {"ack": ack})
        if self.path == "/transfer":
            data = self.body()
            target, amount = data.get("to"), data.get("amount")
            if target not in PEER_IDS or type(amount) is not int or amount <= 0:
                return self.reply(400, {"error": "bad transfer"})
            STATE.transfer(target, amount)
            WAKE[PEER_IDS[target]].set()
            return self.reply(200, {"ok": True})
        if self.path == "/snapshot":
            sid = str(self.body().get("id") or uuid.uuid4().hex)
            STATE.start_snapshot(sid)
            replicate_now()
            return self.reply(200, {"id": sid})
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
