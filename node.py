"""One in-memory replica with reliable, FIFO inter-node HTTP channels."""

import copy
import json
import os
import queue
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote, urlsplit
from urllib.request import Request, build_opener, ProxyHandler


def join_clocks(a, b):
    """Component-wise maximum; absent counters are zero."""
    return {n: max(a.get(n, 0), b.get(n, 0)) for n in a.keys() | b.keys()}


def before(a, b):
    """True exactly when vector a happened strictly before vector b."""
    keys = a.keys() | b.keys()
    return (all(a.get(n, 0) <= b.get(n, 0) for n in keys)
            and any(a.get(n, 0) < b.get(n, 0) for n in keys))


class Replica:
    def __init__(self, node_id, peers):
        self.node_id = node_id
        self.peers = peers
        self.lock = threading.RLock()

        # Chat state is separate from the per-key version clocks.
        self.lamport = 0
        self.vc = {}
        self.seen = {}
        self.messages = []
        self.pending = {}
        self.versions = {}
        self.key_counters = {}

        # Snapshot state for the bank transfer example.
        self.balance = 1000
        self.snapshots = {}
        self.received = set()
        self.sequence = 0

        # One worker per peer: a blocked link cannot block a healthy one.
        # Each FIFO queue is shared by transfers and their snapshot markers.
        self.outboxes = {peer: queue.Queue() for peer in peers}
        for peer in peers:
            threading.Thread(target=self.send_worker, args=(peer,),
                             daemon=True).start()

    def send_worker(self, peer):
        opener = build_opener(ProxyHandler({}))
        outbox = self.outboxes[peer]
        while True:
            envelope = outbox.get()
            data = json.dumps(envelope).encode()
            request = Request("http://" + self.peers[peer] + "/internal",
                              data=data,
                              headers={"Content-Type": "application/json"},
                              method="POST")
            while True:
                try:
                    with opener.open(request, timeout=0.8) as response:
                        response.read()
                        if response.status == 200:
                            break
                except (OSError, ValueError):
                    pass
                time.sleep(0.1)
            outbox.task_done()

    def send(self, peer, kind, payload):
        # All callers hold the lock, so enqueue order follows local events.
        self.sequence += 1
        self.outboxes[peer].put({
            "sender": self.node_id, "sequence": self.sequence,
            "kind": kind, "payload": payload,
        })

    def broadcast(self, kind, payload):
        for peer in self.peers:
            self.send(peer, kind, payload)

    def say(self, text):
        self.lamport += 1
        self.vc[self.node_id] = self.vc.get(self.node_id, 0) + 1
        message = {
            "text": text, "from": self.node_id, "lamport": self.lamport,
            "vc": dict(self.vc), "seen": dict(self.seen),
        }
        self.show_message(message)
        self.broadcast("chat", message)
        return {"ok": True}

    def show_message(self, message):
        sender = message["from"]
        self.messages.append({
            "text": message["text"], "from": sender,
            "lamport": message["lamport"], "vc": message["vc"],
        })
        self.seen[sender] = self.seen.get(sender, 0) + 1

    def receive_chat(self, message):
        sender = message["from"]
        index = message["seen"].get(sender, 0) + 1
        identity = (sender, index)
        if index <= self.seen.get(sender, 0):
            return
        self.pending[identity] = message

        # Delivery (not arrival) is the receive event for both clocks.
        while True:
            ready = None
            for identity, candidate in self.pending.items():
                origin, index = identity
                if (index == self.seen.get(origin, 0) + 1
                        and all(self.seen.get(n, 0) >= count
                                for n, count in candidate["seen"].items())):
                    ready = identity
                    break
            if ready is None:
                break
            candidate = self.pending.pop(ready)
            self.lamport = max(self.lamport, candidate["lamport"]) + 1
            self.vc = join_clocks(self.vc, candidate["vc"])
            self.vc[self.node_id] = self.vc.get(self.node_id, 0) + 1
            self.show_message(candidate)

    def merge_version(self, key, incoming):
        clock = incoming["vc"]
        current = self.versions.get(key, [])
        own = self.key_counters.get(key, 0)
        self.key_counters[key] = max(own, clock.get(self.node_id, 0))

        # Do not resurrect a stale version; equal clocks mean the same write.
        if any(v["vc"] == clock or before(clock, v["vc"]) for v in current):
            return
        # Only causally older versions are replaced. Concurrent ones survive.
        kept = [v for v in current if not before(v["vc"], clock)]
        self.versions[key] = kept + [incoming]

    def put(self, key, value, context):
        clock = {n: count for n, count in context.items() if count > 0}
        clock[self.node_id] = max(clock.get(self.node_id, 0),
                                  self.key_counters.get(key, 0)) + 1
        version = {"value": value, "vc": clock}
        self.merge_version(key, version)
        self.broadcast("version", {"key": key, "version": version})
        return {"ok": True}

    def transfer(self, target, amount):
        if target not in self.peers or not isinstance(amount, int) or amount <= 0:
            raise ValueError("invalid transfer")
        self.balance -= amount
        self.send(target, "money", {"amount": amount})
        return {"ok": True}

    def start_snapshot(self, sid):
        if sid not in self.snapshots:
            self.snapshots[sid] = {
                "balance": self.balance,
                "in_flight": {peer: [] for peer in self.peers},
                "open": set(self.peers),
            }
            self.broadcast("marker", {"id": sid})

    def receive_marker(self, sender, sid):
        # The first marker records local state and closes its incoming channel.
        self.start_snapshot(sid)
        self.snapshots[sid]["open"].discard(sender)

    def receive_money(self, sender, amount):
        # Log transfers on every snapshot whose incoming channel is still open.
        for snapshot in self.snapshots.values():
            if sender in snapshot["open"]:
                snapshot["in_flight"][sender].append(amount)
        self.balance += amount

    def snapshot_view(self, sid):
        snapshot = self.snapshots.get(sid)
        if snapshot is None:
            return None
        return {
            "done": not snapshot["open"],
            "balance": snapshot["balance"],
            "in_flight": copy.deepcopy(snapshot["in_flight"]),
        }

    def receive(self, envelope):
        sender = envelope["sender"]
        identity = (sender, envelope["sequence"])
        if identity in self.received:
            return {"ok": True}
        kind, payload = envelope["kind"], envelope["payload"]
        if kind == "chat":
            self.receive_chat(payload)
        elif kind == "version":
            self.merge_version(payload["key"], payload["version"])
        elif kind == "money":
            self.receive_money(sender, payload["amount"])
        elif kind == "marker":
            self.receive_marker(sender, payload["id"])
        else:
            raise ValueError("invalid envelope")
        self.received.add(identity)
        return {"ok": True}


class Handler(BaseHTTPRequestHandler):
    def reply(self, status, body):
        data = json.dumps(body).encode()
        try:
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
        except (BrokenPipeError, ConnectionResetError):
            # The sender may retry after its connection timed out.
            pass

    def body(self):
        return json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or "{}")

    def dispatch(self, method):
        replica = self.server.replica
        path = urlsplit(self.path).path
        try:
            body = self.body() if method in ("POST", "PUT") else {}
            with replica.lock:
                status, data = 200, None
                if method == "GET" and path == "/health":
                    data = {"node": replica.node_id}
                elif method == "GET" and path == "/log":
                    data = {"messages": copy.deepcopy(replica.messages)}
                elif path.startswith("/kv/"):
                    key = unquote(path[len("/kv/"):])
                    if method == "GET":
                        data = {"versions": copy.deepcopy(replica.versions.get(key, []))}
                    elif method == "PUT":
                        data = replica.put(key, body["value"], body.get("context", {}))
                elif method == "POST" and path == "/say":
                    data = replica.say(body["text"])
                elif method == "POST" and path == "/internal":
                    data = replica.receive(body)
                elif method == "GET" and path == "/balance":
                    data = {"balance": replica.balance}
                elif method == "POST" and path == "/transfer":
                    data = replica.transfer(body["to"], body["amount"])
                elif method == "POST" and path == "/snapshot":
                    sid = uuid.uuid4().hex
                    replica.start_snapshot(sid)
                    data = {"id": sid}
                elif method == "GET" and path.startswith("/snapshot/"):
                    data = replica.snapshot_view(unquote(path[len("/snapshot/"):]))
                if data is None:
                    status, data = 404, {"error": "not found"}
        except (ValueError, KeyError, TypeError, AttributeError):
            status, data = 400, {"error": "invalid request"}
        self.reply(status, data)

    def do_GET(self):
        self.dispatch("GET")

    def do_POST(self):
        self.dispatch("POST")

    def do_PUT(self):
        self.dispatch("PUT")

    def log_message(self, *args):
        pass


def create_server(node_id, peers, port=8000):
    server = ThreadingHTTPServer(("0.0.0.0", port), Handler)
    server.replica = Replica(node_id, peers)
    return server


if __name__ == "__main__":
    node_id = os.environ["NODE_ID"]
    peers = {address.split(":", 1)[0]: address
             for address in os.environ.get("PEERS", "").split(",") if address}
    create_server(node_id, peers).serve_forever()
