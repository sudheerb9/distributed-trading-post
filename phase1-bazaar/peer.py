"""
peer.py

One bazaar participant (one OS process). Every peer is both a TCP server and a client:
- Buyers flood lookups, collect replies, then buy directly from a chosen seller.
- Sellers answer matching lookups and serve direct buy requests.

Wire format: newline-delimited JSON over raw TCP sockets.
"""

import socket
import threading
import json
import sys
import random
import time
import os
import datetime
from collections import defaultdict

# Tunables (kept small so the demo feels "alive")
PRODUCTS      = ["fish", "salt", "boar"]
N_STOCK       = 5          # seller stock before restock
BUY_WAIT_MIN  = 0.5        # seconds between buyer attempts (normal mode)
BUY_WAIT_MAX  = 1.5
SOCKET_TIMEOUT= 5.0        # seconds for blocking socket calls
CONNECT_RETRY = 3          # times to retry a failed connection


def ts() -> str:
    """Timestamp used in console/log output."""
    return datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


def send_msg(sock: socket.socket, obj: dict) -> None:
    """Send one JSON message (newline-terminated)."""
    sock.sendall((json.dumps(obj) + "\n").encode())


def recv_msg(sock: socket.socket) -> dict | None:
    """Read one JSON message. Returns None on EOF."""
    buf = b""
    while True:
        chunk = sock.recv(4096)
        if not chunk:
            return None
        buf += chunk
        if b"\n" in buf:
            line, _ = buf.split(b"\n", 1)
            return json.loads(line.decode())


def connect_to(host: str, port: int) -> socket.socket | None:
    """Open a TCP connection with a few quick retries."""
    for attempt in range(CONNECT_RETRY):
        try:
            s = socket.create_connection((host, port), timeout=SOCKET_TIMEOUT)
            return s
        except OSError:
            time.sleep(0.1 * (attempt + 1))
    return None


# Peer class

class Peer:
    def __init__(self, peer_id: int, host: str, port: int,
                 role: str, product: str,
                 neighbors: list[tuple[int, str, int]],
                 hopcount: int, log_file: str):
        """Create a peer from the JSON config sent by the parent."""
        self.peer_id   = peer_id
        self.host      = host
        self.port      = port
        self.role      = role
        self.product   = product            # seller: selling; buyer: wanting
        self.neighbors = neighbors          # [(id, host, port), ...]
        self.hopcount  = hopcount
        self.log_file  = log_file

        # Seller state
        self.stock     = N_STOCK
        self.stock_lock= threading.Lock()

        # Lookup de-duplication
        self.seen_ids : set[str] = set()
        self.seen_lock = threading.Lock()

        # Reply aggregation for buyer lookups: msg_id → seller_ids
        self.pending   : dict[str, list] = {}
        self.pending_events : dict[str, threading.Event] = {}
        self.pending_lock = threading.Lock()

        # Measurement
        self.response_times : list[float] = []

        self._log(f"Peer {self.peer_id} starting — role={self.role} "
                  f"product={self.product} neighbours={[n[0] for n in self.neighbors]}")

    # logging

    def _log(self, msg: str) -> None:
        line = f"{ts()}  [peer {self.peer_id}]  {msg}"
        print(line, flush=True)
        with open(self.log_file, "a") as f:
            f.write(line + "\n")

    # server

    def start_server(self) -> None:
        """Accept connections and handle each on its own thread."""
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind((self.host, self.port))
        srv.listen(32)
        self._log(f"Listening on {self.host}:{self.port}")
        while True:
            conn, addr = srv.accept()
            t = threading.Thread(target=self._handle_conn, args=(conn,), daemon=True)
            t.start()

    def _handle_conn(self, conn: socket.socket) -> None:
        """Handle one connection (single message)."""
        try:
            msg = recv_msg(conn)
            if msg is None:
                return
            mtype = msg.get("type")
            if   mtype == "lookup" : self._handle_lookup(msg, conn)
            elif mtype == "reply"  : self._handle_reply(msg)
            elif mtype == "buy"    : self._handle_buy(msg, conn)
        except Exception as e:
            self._log(f"Handler error: {e}")
        finally:
            conn.close()

    # lookup (flooding)

    def _handle_lookup(self, msg: dict, conn: socket.socket) -> None:
        """Process a flooded lookup: maybe reply, maybe forward."""
        msg_id  = msg["msg_id"]
        product = msg["product"]
        hops    = msg["hopcount"]
        path    = msg["path"]           # peers visited so far (buyer first)

        # Drop duplicates (flooding means the same msg can arrive multiple ways)
        with self.seen_lock:
            if msg_id in self.seen_ids:
                return
            self.seen_ids.add(msg_id)

        # If we sell the requested product, reply back along the recorded path.
        if self.role == "seller" and self.product == product:
            self._send_reply(msg_id, path)

        # Forward if we still have hop budget.
        if hops > 1:
            fwd = dict(msg, hopcount=hops - 1, path=path + [self.peer_id])
            self._flood_to_neighbors(fwd, exclude_peer=path[-1] if path else -1)

    def _flood_to_neighbors(self, msg: dict, exclude_peer: int) -> None:
        """Flood to all neighbors except the sender."""
        for (nid, nhost, nport) in self.neighbors:
            if nid == exclude_peer:
                continue
            threading.Thread(
                target=self._send_one, args=(nhost, nport, msg), daemon=True
            ).start()

    def _send_one(self, host: str, port: int, msg: dict) -> None:
        """Fire-and-forget one message."""
        sock = connect_to(host, port)
        if sock:
            try:
                send_msg(sock, msg)
            finally:
                sock.close()

    # reply

    def _send_reply(self, msg_id: str, path: list[int]) -> None:
        """Send a reply one hop backward along the lookup path."""
        reply = {
            "type"     : "reply",
            "msg_id"   : msg_id,
            "seller_id": self.peer_id,
            "product"  : self.product,
            "path"     : path,
        }
        if not path:
            return
        # Next hop is the peer just before us on the recorded path.
        next_hop_id = path[-1]
        nhost, nport = self._neighbor_addr(next_hop_id)
        if nhost:
            sock = connect_to(nhost, nport)
            if sock:
                try:
                    send_msg(sock, reply)
                finally:
                    sock.close()

    def _handle_reply(self, msg: dict) -> None:
        """Record replies for our lookup, otherwise relay them back one step."""
        msg_id    = msg["msg_id"]
        path      = msg["path"]

        # Buyer collects replies under its pending msg_id.
        with self.pending_lock:
            if msg_id in self.pending:
                self.pending[msg_id].append(msg["seller_id"])
                self.pending_events[msg_id].set()
                return

        # Not us: relay backward along the recorded path.
        if len(path) < 2:
            return
        my_idx = None
        for i, pid in enumerate(path):
            if pid == self.peer_id:
                my_idx = i
                break
        if my_idx is None or my_idx == 0:
            return
        next_hop_id = path[my_idx - 1]
        nhost, nport = self._neighbor_addr(next_hop_id)
        if nhost:
            sock = connect_to(nhost, nport)
            if sock:
                try:
                    send_msg(sock, msg)
                finally:
                    sock.close()

    # buy

    def _handle_buy(self, msg: dict, conn: socket.socket) -> None:
        """Handle a direct buy request."""
        product = msg["product"]
        buyer   = msg["buyer_id"]

        with self.stock_lock:
            if self.role == "seller" and self.product == product and self.stock > 0:
                self.stock -= 1
                status = "ok"
                remaining = self.stock
            else:
                status = "out_of_stock"
                remaining = self.stock

        ack = {"type": "buy_ack", "seller_id": self.peer_id,
               "product": product, "status": status}
        send_msg(conn, ack)

        if status == "ok":
            self._log(f"SOLD {product} to buyer {buyer} "
                      f"(stock remaining: {remaining})")
            if remaining == 0:
                self._restock()
        else:
            self._log(f"Buy from {buyer} rejected — out_of_stock ({product})")

    def _restock(self) -> None:
        """When stock hits zero, switch product and restock."""
        new_product = random.choice(PRODUCTS)
        with self.stock_lock:
            self.product = new_product
            self.stock   = N_STOCK
        self._log(f"Restocked: now selling {self.product} (x{N_STOCK})")

    # buyer loop

    def buyer_loop(self, n_requests: int = 0) -> None:
        """Buyer mode: lookup random products and try to buy them."""
        count = 0
        while True:
            product = random.choice(PRODUCTS)
            self._log(f"Looking up: {product}")
            t0 = time.perf_counter()
            sellers = self._do_lookup(product)
            elapsed_ms = (time.perf_counter() - t0) * 1000
            self.response_times.append(elapsed_ms)

            # Machine-readable line for the measurement harness.
            print(f"TIMING peer={self.peer_id} req={count} "
                  f"product={product} lookup_ms={elapsed_ms:.3f} "
                  f"found={len(sellers)}",
                  flush=True)

            if sellers:
                chosen = random.choice(sellers)
                self._log(f"Found sellers {sellers} for {product}; "
                          f"choosing {chosen}")
                self._do_buy(chosen, product)
            else:
                self._log(f"No seller found for {product}")

            count += 1
            if n_requests > 0 and count >= n_requests:
                break

            # Measurements run back-to-back; interactive runs pause a bit.
            if n_requests == 0:
                time.sleep(random.uniform(BUY_WAIT_MIN, BUY_WAIT_MAX))

    def _do_lookup(self, product: str) -> list[int]:
        """Flood a lookup and return the set of sellers that replied."""
        REPLY_TIMEOUT      = 0.5    # max wait for first reply (seconds)
        REPLY_EXTRA_WINDOW = 0.05   # extra window after first reply arrives

        msg_id = f"{self.peer_id}-{int(time.time()*1000)}-{random.randint(0,9999)}"
        event  = threading.Event()

        with self.pending_lock:
            self.pending[msg_id]        = []
            self.pending_events[msg_id] = event

        lookup_msg = {
            "type"    : "lookup",
            "msg_id"  : msg_id,
            "buyer_id": self.peer_id,
            "product" : product,
            "hopcount": self.hopcount,
            "path"    : [self.peer_id],
        }

        with self.seen_lock:
            self.seen_ids.add(msg_id)

        self._flood_to_neighbors(lookup_msg, exclude_peer=-1)

        # Wait for the first reply, then a small grace window for more replies.
        got_reply = event.wait(timeout=REPLY_TIMEOUT)

        if got_reply:
            time.sleep(REPLY_EXTRA_WINDOW)

        with self.pending_lock:
            sellers = list(self.pending.pop(msg_id, []))
            self.pending_events.pop(msg_id, None)

        return sellers

    def _do_buy(self, seller_id: int, product: str) -> None:
        """Directly contact seller_id and attempt to buy."""
        nhost, nport = self._any_peer_addr(seller_id)
        if nhost is None:
            self._log(f"Cannot find address for seller {seller_id}")
            return

        sock = connect_to(nhost, nport)
        if sock is None:
            self._log(f"Failed to connect to seller {seller_id}")
            return

        try:
            buy_msg = {"type": "buy", "seller_id": seller_id,
                       "buyer_id": self.peer_id, "product": product}
            send_msg(sock, buy_msg)
            ack = recv_msg(sock)
            if ack and ack.get("status") == "ok":
                self._log(f"BOUGHT {product} from peer {seller_id}")
            else:
                self._log(f"Buy failed ({ack})")
        finally:
            sock.close()

    # address helpers

    def _neighbor_addr(self, peer_id: int) -> tuple[str | None, int | None]:
        for (nid, nhost, nport) in self.neighbors:
            if nid == peer_id:
                return nhost, nport
        return None, None

    def _any_peer_addr(self, peer_id: int) -> tuple[str | None, int | None]:
        """Look up address in the full all_peers registry set by run()."""
        return self.all_peers.get(peer_id, (None, None))

    # entry point

    def run(self, all_peers: dict[int, tuple[str, int]],
            n_requests: int = 0) -> None:
        """
        Start the server thread, then (if buyer) start the buyer loop.

        Parameters
        ----------
        all_peers   : mapping peer_id → (host, port) for direct buy connections
        n_requests  : stop buyer after this many lookups (0 = run forever)
        """
        self.all_peers = all_peers

        # Server thread
        t = threading.Thread(target=self.start_server, daemon=True)
        t.start()

        # Give the server a moment to bind
        time.sleep(0.3)

        if self.role == "buyer":
            self.buyer_loop(n_requests=n_requests)
        else:
            # Sellers just serve — keep main thread alive
            while True:
                time.sleep(60)


# CLI entry point

def main():
    """Entry point: read one JSON config line from stdin and start the peer."""
    config    = json.loads(sys.stdin.readline())
    peer_id   = config["peer_id"]
    host      = config["host"]
    port      = config["port"]
    role      = config["role"]
    product   = config["product"]
    neighbors = [tuple(n) for n in config["neighbors"]]   # [(id,host,port),…]
    hopcount  = config["hopcount"]
    log_file  = config["log_file"]
    all_peers = {int(k): tuple(v) for k, v in config["all_peers"].items()}

    n_requests = config.get("n_requests", 0)   # 0 = run forever
    p = Peer(peer_id, host, port, role, product,
             neighbors, hopcount, log_file)
    p.run(all_peers, n_requests=n_requests)


if __name__ == "__main__":
    main()
