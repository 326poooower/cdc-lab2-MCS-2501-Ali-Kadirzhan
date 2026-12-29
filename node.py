import copy
import http.client
import json
import os
import queue
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ.get("NODE_ID", "node-a")
PEERS_RAW = os.environ.get("PEERS", "")
PEERS = ["".join(p.split()) for p in PEERS_RAW.split(",") if p.strip()]


def vc_clean(vc: dict) -> dict:
    return {k: v for k, v in vc.items() if v > 0}


def vc_leq(a: dict, b: dict) -> bool:
    keys = set(a.keys()) | set(b.keys())
    return all(a.get(k, 0) <= b.get(k, 0) for k in keys)


def vc_eq(a: dict, b: dict) -> bool:
    keys = set(a.keys()) | set(b.keys())
    return all(a.get(k, 0) == b.get(k, 0) for k in keys)


def vc_dominates(a: dict, b: dict) -> bool:
    return vc_leq(b, a) and not vc_eq(a, b)


def vc_merge_max(a: dict, b: dict) -> dict:
    keys = set(a.keys()) | set(b.keys())
    return vc_clean({k: max(a.get(k, 0), b.get(k, 0)) for k in keys})


class PeerSender:
    def __init__(self, peer: str):
        self.peer = peer
        if ":" in peer:
            host, port_s = peer.rsplit(":", 1)
            self.host, self.port = host, int(port_s)
        else:
            self.host, self.port = peer, 8000
        self.q = queue.Queue()
        threading.Thread(target=self._worker, daemon=True).start()

    def enqueue(self, path: str, payload: dict):
        self.q.put((path, payload))

    def _post_once(self, path: str, payload: dict, timeout: float = 0.25) -> bool:
        body = json.dumps(payload).encode("utf-8")
        conn = None
        try:
            conn = http.client.HTTPConnection(self.host, self.port, timeout=timeout)
            conn.request(
                "POST",
                path,
                body=body,
                headers={"Content-Type": "application/json", "Connection": "close"},
            )
            resp = conn.getresponse()
            resp.read()
            return 200 <= resp.status < 300
        except Exception:
            return False
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass

    def _worker(self):
        while True:
            path, payload = self.q.get()
            delay = 0.05
            while not self._post_once(path, payload):
                time.sleep(delay)
                delay = min(0.25, delay * 1.2)
            self.q.task_done()


class NodeState:
    def __init__(self, node_id: str, peers: list[str]):
        self.node_id = node_id
        self.peers = peers
        self.peer_names = [p.split(":")[0] for p in peers]
        self.senders = {p: PeerSender(p) for p in peers}
        self.lock = threading.Lock()

        # Parts 1-3: chat, Lamport, vector clock, causal order
        self.lamport = 0
        self.vc = {}
        self.seen = {}
        self.delivered_ids = set()
        self.messages = []
        self.pending = []

        # Part 4: replicated KV store
        self.kv = {}
        self.kv_own_counter = {}
        self.kv_seen_ops = set()

        # Part 6: Chandy-Lamport snapshot
        self.balance = 1000
        self.seen_tx = set()
        self.snapshots = {}

    def _broadcast(self, path: str, payload: dict):
        for sender in self.senders.values():
            sender.enqueue(path, payload)

    # --- Chat & Clocks (Parts 1-3) ---
    def say(self, text: str):
        with self.lock:
            msg_id = uuid.uuid4().hex
            self.lamport += 1
            self.vc[self.node_id] = self.vc.get(self.node_id, 0) + 1
            vc_copy = vc_clean(self.vc)
            seen_snapshot = dict(self.seen)

            msg = {
                "id": msg_id,
                "text": text,
                "from": self.node_id,
                "lamport": self.lamport,
                "vc": vc_copy,
                "seen": seen_snapshot,
            }
            self.delivered_ids.add(msg_id)
            self.seen[self.node_id] = self.seen.get(self.node_id, 0) + 1
            self.messages.append({
                "text": text,
                "from": self.node_id,
                "lamport": self.lamport,
                "vc": dict(vc_copy),
            })
            self._broadcast("/internal/chat", msg)
        return {"ok": True, "id": msg_id}

    def _can_deliver(self, msg: dict) -> bool:
        msg_seen = msg.get("seen", {})
        for node, count in msg_seen.items():
            if self.seen.get(node, 0) < count:
                return False
        return True

    def _deliver_locked(self, msg: dict):
        sender = msg["from"]
        msg_vc = vc_clean(msg.get("vc", {}))
        msg_lamport = msg.get("lamport", 0)

        self.lamport = max(self.lamport, msg_lamport) + 1
        merged = vc_merge_max(self.vc, msg_vc)
        merged[self.node_id] = merged.get(self.node_id, 0) + 1
        self.vc = merged

        self.delivered_ids.add(msg["id"])
        self.seen[sender] = self.seen.get(sender, 0) + 1
        self.messages.append({
            "text": msg["text"],
            "from": sender,
            "lamport": msg_lamport,
            "vc": dict(msg_vc),
        })

    def receive_chat(self, msg: dict):
        with self.lock:
            if msg["id"] in self.delivered_ids:
                return
            if any(p["id"] == msg["id"] for p in self.pending):
                return
            self.pending.append(msg)

            progressed = True
            while progressed:
                progressed = False
                still_pending = []
                for item in self.pending:
                    if item["id"] in self.delivered_ids:
                        continue
                    if self._can_deliver(item):
                        self._deliver_locked(item)
                        progressed = True
                    else:
                        still_pending.append(item)
                self.pending = still_pending

    def get_log(self):
        with self.lock:
            return {"messages": copy.deepcopy(self.messages)}

    # --- Replicated KV Store (Part 4) ---
    def get_kv(self, key: str):
        with self.lock:
            return {"versions": copy.deepcopy(self.kv.get(key, []))}

    def _apply_kv_version_locked(self, key: str, value, vc: dict):
        vc = vc_clean(vc)
        if vc.get(self.node_id, 0) > self.kv_own_counter.get(key, 0):
            self.kv_own_counter[key] = vc[self.node_id]

        existing = self.kv.get(key, [])
        kept = [v for v in existing if not vc_dominates(vc, v["vc"])]
        if any(vc_dominates(v["vc"], vc) or vc_eq(v["vc"], vc) for v in kept):
            self.kv[key] = kept
            return
        kept.append({"value": value, "vc": vc})
        self.kv[key] = kept

    def put_kv(self, key: str, value, context: dict):
        op_id = uuid.uuid4().hex
        with self.lock:
            base = vc_clean(context) if isinstance(context, dict) else {}
            existing = self.kv.get(key, [])
            current_own = max(
                [self.kv_own_counter.get(key, 0), base.get(self.node_id, 0)]
                + [v["vc"].get(self.node_id, 0) for v in existing]
            )
            new_own = current_own + 1
            self.kv_own_counter[key] = new_own

            new_vc = dict(base)
            new_vc[self.node_id] = new_own

            self.kv_seen_ops.add(op_id)
            self._apply_kv_version_locked(key, value, new_vc)
            payload = {"op_id": op_id, "key": key, "value": value, "vc": new_vc}
            self._broadcast("/internal/kv", payload)
        return {"ok": True, "vc": new_vc}

    def receive_kv(self, payload: dict):
        with self.lock:
            op_id = payload.get("op_id")
            if op_id in self.kv_seen_ops:
                return
            self.kv_seen_ops.add(op_id)
            self._apply_kv_version_locked(payload["key"], payload["value"], payload["vc"])

    # --- Chandy-Lamport Snapshot (Part 6: balances + in-flight transfers) ---
    def get_balance(self):
        with self.lock:
            return {"balance": self.balance}

    def transfer(self, to_node: str, amount: int):
        amount = int(amount)
        tx_id = uuid.uuid4().hex
        target_peer = next((p for p in self.peers if p.split(":")[0] == to_node or p == to_node), None)
        with self.lock:
            self.balance -= amount
            if target_peer and target_peer in self.senders:
                self.senders[target_peer].enqueue(
                    "/internal/transfer",
                    {"tx_id": tx_id, "from": self.node_id, "amount": amount},
                )
        return {"ok": True}

    def receive_transfer(self, payload: dict):
        tx_id = payload.get("tx_id")
        sender = payload["from"]
        amount = int(payload["amount"])
        with self.lock:
            if tx_id in self.seen_tx:
                return
            self.seen_tx.add(tx_id)
            for snap in self.snapshots.values():
                if snap["recording"].get(sender, False):
                    snap["in_flight"].setdefault(sender, []).append(amount)
            self.balance += amount

    def start_snapshot(self, snap_id: str | None = None):
        sid = snap_id or uuid.uuid4().hex[:8]
        with self.lock:
            if sid not in self.snapshots:
                recording = {name: True for name in self.peer_names}
                self.snapshots[sid] = {
                    "done": all(not r for r in recording.values()),
                    "balance": self.balance,
                    "in_flight": {name: [] for name in self.peer_names},
                    "recording": recording,
                }
                self._broadcast("/internal/marker", {"id": sid, "from": self.node_id})
        return {"id": sid}

    def receive_marker(self, payload: dict):
        sid = payload["id"]
        sender = payload["from"]
        with self.lock:
            if sid not in self.snapshots:
                recording = {name: True for name in self.peer_names}
                recording[sender] = False
                self.snapshots[sid] = {
                    "done": all(not r for r in recording.values()),
                    "balance": self.balance,
                    "in_flight": {name: [] for name in self.peer_names},
                    "recording": recording,
                }
                self._broadcast("/internal/marker", {"id": sid, "from": self.node_id})
            else:
                snap = self.snapshots[sid]
                snap["recording"][sender] = False
                snap["done"] = all(not r for r in snap["recording"].values())

    def get_snapshot(self, sid: str):
        with self.lock:
            snap = self.snapshots.get(sid)
            if not snap:
                return None
            return {
                "done": snap["done"],
                "balance": snap["balance"],
                "in_flight": copy.deepcopy(snap["in_flight"]),
            }


STATE = NodeState(NODE_ID, PEERS)


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.0"

    def _clean_path(self) -> str:
        return self.path.split("?", 1)[0]

    def _read_json(self):
        length = int(self.headers.get("Content-Length", "0"))
        if length == 0:
            return {}
        raw = self.rfile.read(length)
        if not raw:
            return {}
        return json.loads(raw.decode("utf-8"))

    def _send_json(self, code: int, obj: dict):
        body = json.dumps(obj).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        path = self._clean_path()
        if path == "/health":
            self._send_json(200, {"status": "ok", "node": NODE_ID})
        elif path == "/log":
            self._send_json(200, STATE.get_log())
        elif path.startswith("/kv/"):
            self._send_json(200, STATE.get_kv(path[4:]))
        elif path == "/balance":
            self._send_json(200, STATE.get_balance())
        elif path.startswith("/snapshot/"):
            snap = STATE.get_snapshot(path[10:])
            if snap is None:
                self._send_json(404, {"error": "unknown snapshot"})
            else:
                self._send_json(200, snap)
        else:
            self._send_json(404, {"error": "not found"})

    def do_PUT(self):
        path = self._clean_path()
        payload = self._read_json()
        if path.startswith("/kv/"):
            res = STATE.put_kv(path[4:], payload.get("value"), payload.get("context", {}))
            self._send_json(200, res)
        else:
            self._send_json(404, {"error": "not found"})

    def do_POST(self):
        path = self._clean_path()
        payload = self._read_json()
        if path == "/say":
            self._send_json(200, STATE.say(payload.get("text", "")))
        elif path == "/internal/chat":
            STATE.receive_chat(payload)
            self._send_json(200, {"ok": True})
        elif path.startswith("/kv/"):
            res = STATE.put_kv(path[4:], payload.get("value"), payload.get("context", {}))
            self._send_json(200, res)
        elif path == "/internal/kv":
            STATE.receive_kv(payload)
            self._send_json(200, {"ok": True})
        elif path == "/transfer":
            res = STATE.transfer(payload.get("to", ""), payload.get("amount", 0))
            self._send_json(200, res)
        elif path == "/internal/transfer":
            STATE.receive_transfer(payload)
            self._send_json(200, {"ok": True})
        elif path == "/snapshot":
            res = STATE.start_snapshot(payload.get("id"))
            self._send_json(200, res)
        elif path == "/internal/marker":
            STATE.receive_marker(payload)
            self._send_json(200, {"ok": True})
        else:
            self._send_json(404, {"error": "not found"})

    def log_message(self, format, *args):
        return


def main():
    server = ThreadingHTTPServer(("0.0.0.0", 8000), Handler)
    server.daemon_threads = True
    print(f"[{NODE_ID}] listening on 0.0.0.0:8000 peers={PEERS}", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
