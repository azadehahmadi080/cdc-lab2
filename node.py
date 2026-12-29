"""One node of the chat. Part 1: Lamport clocks and exactly-once delivery."""
import json
import os
import queue
import threading
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]                 # e.g. "node-a"
PEERS = os.environ["PEERS"].split(",")          # e.g. ["node-b:8000", "node-c:8000"]

lock = threading.Lock()                         # protects everything below
lamport = 0
vc = {}                                         # vector clock: node -> counter
sent = 0                                        # how many messages this node has created
log = []                                        # messages in the order we received them
received = set()                                # ids of messages already in the log
waiting = []                                    # messages that arrived too early
store = {}                                      # key -> list of versions {"value", "vc"}
used = {}                                       # key -> highest counter this node has used
outbox = {peer: queue.Queue() for peer in PEERS}
names = [peer.split(":")[0] for peer in PEERS]  # "node-b:8000" -> "node-b"
balance = 1000
transfers_sent = 0
transfers_received = set()                      # ids, so money is never added twice
snapshots = {}                                  # id -> what this node recorded
started = 0                                     # snapshots started here


def count_seen():
    """How many messages from each node are in my log."""
    seen = {}
    for message in log:
        seen[message["from"]] = seen.get(message["from"], 0) + 1
    return seen


def say(text):
    global lamport, sent
    with lock:
        lamport += 1                            # sending is one event, even with two receivers
        sent += 1
        seen = count_seen()                     # what I had before this message
        vc[NODE_ID] = vc.get(NODE_ID, 0) + 1    # sending adds 1 to my own counter
        message = {"id": f"{NODE_ID}:{sent}", "text": text, "from": NODE_ID, "lamport": lamport,
                   "vc": dict(vc), "seen": seen}                       # a copy, so it never changes later
        received.add(message["id"])
        log.append(message)
        for q in outbox.values():
            q.put(message)


def receive(message):
    with lock:
        if message["id"] in received:           # duplicate: ignore, the clocks do not change
            return
        received.add(message["id"])
        waiting.append(message)
        show_ready()


def show_ready():
    """Show every waiting message whose earlier messages are all in the log."""
    global lamport
    progress = True
    while progress:                             # one shown message can unlock another
        progress = False
        for message in list(waiting):
            seen = count_seen()
            if all(seen.get(node, 0) >= count for node, count in message["seen"].items()):
                waiting.remove(message)
                lamport = max(lamport, message["lamport"]) + 1
                for node, count in message["vc"].items():
                    vc[node] = max(vc.get(node, 0), count)
                vc[NODE_ID] = vc.get(NODE_ID, 0) + 1
                log.append(message)             # keeps the sender's clocks
                progress = True


def covers(x, y):
    """True if clock x is equal to or after clock y."""
    return all(x.get(node, 0) >= count for node, count in y.items())


def add_version(key, new):
    """Keep every version unless another one is after it."""
    versions = store.get(key, [])
    if any(covers(old["vc"], new["vc"]) for old in versions):
        return                                  # duplicate or out of date
    store[key] = [old for old in versions if not covers(new["vc"], old["vc"])] + [new]


def put(key, value, context):
    with lock:
        clock = dict(context)                   # what the client has read
        used[key] = max(used.get(key, 0), clock.get(NODE_ID, 0)) + 1
        clock[NODE_ID] = used[key]              # never the same counter twice
        version = {"value": value, "vc": clock}
        add_version(key, version)
        for q in outbox.values():
            q.put({"key": key, "version": version})


def transfer(to, amount):
    global balance, transfers_sent
    with lock:
        balance -= amount                       # the money leaves at once
        transfers_sent += 1
        outbox[PEERS[names.index(to)]].put({"path": "/money", "from": NODE_ID, "amount": amount,
                                            "id": f"{NODE_ID}:{transfers_sent}"})


def receive_money(message):
    global balance
    with lock:
        if message["id"] in transfers_received:
            return
        transfers_received.add(message["id"])
        balance += message["amount"]
        for snap in snapshots.values():         # still recording this channel: it was in flight
            if message["from"] in snap["recording"]:
                snap["in_flight"][message["from"]].append(message["amount"])


def record(sid):
    """Save my balance and send a marker to everyone. The caller holds the lock."""
    snapshots[sid] = {"balance": balance, "in_flight": {name: [] for name in names},
                      "recording": set(names)}
    for q in outbox.values():                   # same queue as money, so the order is kept (FIFO)
        q.put({"path": "/marker", "from": NODE_ID, "snapshot": sid})


def receive_marker(message):
    with lock:
        sid = message["snapshot"]
        if sid not in snapshots:                # first marker: record now
            record(sid)
        snapshots[sid]["recording"].discard(message["from"])    # this channel is finished


def sender(peer):
    """Background thread: deliver messages to one peer, retry until it succeeds."""
    while True:
        message = outbox[peer].get()
        path = message.get("path") or ("/replicate" if "key" in message else "/message")
        request = urllib.request.Request(f"http://{peer}{path}", json.dumps(message).encode(),
                                         {"Content-Type": "application/json"})
        while True:
            try:
                with urllib.request.urlopen(request, timeout=1):
                    break
            except OSError:                     # peer unreachable or too slow
                time.sleep(0.2)


class Handler(BaseHTTPRequestHandler):
    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        return json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or "{}")

    def do_GET(self):
        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})
        if self.path == "/log":
            with lock:
                messages = list(log)
            return self.reply(200, {"messages": messages})
        if self.path == "/balance":
            with lock:
                return self.reply(200, {"balance": balance})
        if self.path.startswith("/snapshot/"):
            with lock:
                snap = snapshots.get(self.path[len("/snapshot/"):])
                if snap is None:
                    return self.reply(404, {"error": "unknown snapshot"})
                answer = {"done": not snap["recording"], "balance": snap["balance"],
                          "in_flight": {k: list(v) for k, v in snap["in_flight"].items()}}
            return self.reply(200, answer)
        if self.path.startswith("/kv/"):
            with lock:
                versions = list(store.get(self.path[4:], []))
            return self.reply(200, {"versions": versions})
        self.reply(404, {"error": "not found"})

    def do_PUT(self):
        if self.path.startswith("/kv/"):
            data = self.body()
            put(self.path[4:], data["value"], data.get("context", {}))
            return self.reply(200, {"ok": True})
        self.reply(404, {"error": "not found"})

    def do_POST(self):
        global started
        if self.path == "/transfer":            # from a client
            data = self.body()
            transfer(data["to"], data["amount"])
            return self.reply(200, {"ok": True})
        if self.path == "/snapshot":            # from a client
            self.body()
            with lock:
                started += 1
                sid = f"{NODE_ID}-{started}"
                record(sid)
            return self.reply(200, {"id": sid})
        if self.path == "/money":               # from another node
            receive_money(self.body())
            return self.reply(200, {"ok": True})
        if self.path == "/marker":
            receive_marker(self.body())
            return self.reply(200, {"ok": True})
        if self.path == "/say":                 # from a client
            say(self.body()["text"])
            return self.reply(200, {"ok": True})
        if self.path == "/replicate":           # a version from another node
            data = self.body()
            with lock:
                add_version(data["key"], data["version"])
            return self.reply(200, {"ok": True})
        if self.path == "/message":             # from another node
            receive(self.body())
            return self.reply(200, {"ok": True})
        self.reply(404, {"error": "not found"})

    def log_message(self, *args):
        pass


for peer in PEERS:
    threading.Thread(target=sender, args=(peer,), daemon=True).start()
ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
