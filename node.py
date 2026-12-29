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
outbox = {peer: queue.Queue() for peer in PEERS}


def say(text):
    global lamport, sent
    with lock:
        lamport += 1                            # sending is one event, even with two receivers
        sent += 1
        vc[NODE_ID] = vc.get(NODE_ID, 0) + 1    # sending adds 1 to my own counter
        message = {"id": f"{NODE_ID}:{sent}", "text": text, "from": NODE_ID, "lamport": lamport,
                   "vc": dict(vc)}                       # a copy, so it never changes later
        received.add(message["id"])
        log.append(message)
        for q in outbox.values():
            q.put(message)


def receive(message):
    global lamport
    with lock:
        if message["id"] in received:           # duplicate: ignore, the clock does not change
            return
        received.add(message["id"])
        lamport = max(lamport, message["lamport"]) + 1
        for node, count in message["vc"].items():
            vc[node] = max(vc.get(node, 0), count)
        vc[NODE_ID] = vc.get(NODE_ID, 0) + 1    # receiving also adds 1
        log.append(message)                     # keeps the sender's clocks


def sender(peer):
    """Background thread: deliver messages to one peer, retry until it succeeds."""
    while True:
        message = outbox[peer].get()
        request = urllib.request.Request(f"http://{peer}/message", json.dumps(message).encode(),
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
        self.reply(404, {"error": "not found"})

    def do_POST(self):
        if self.path == "/say":                 # from a client
            say(self.body()["text"])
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
