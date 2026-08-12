# peer.py — Asterix and the Trading Post (HW4)
#
# Each peer runs a TCP server and (optionally) buyer/seller client loops.
# One peer is elected coordinator ("trader") using bully election.
# Sellers deposit inventory with the trader; buyers submit BUY_REQUESTs to the trader.
# Fairness is enforced at the trader using vector-clock ordering.
# Wire format: NDJSON (one JSON object per line) over raw TCP sockets.

from __future__ import annotations

import datetime
import json
import os
import random
import socket
import sys
import threading
import time
from dataclasses import dataclass
from typing import Any

PRODUCTS = ["fish", "salt", "boar"]
PRICES = {"fish": 10, "salt": 5, "boar": 20}
COMMISSION_RATE = 0.05

SOCKET_TIMEOUT = 5.0
CONNECT_RETRY = 3

ELECTION_OK_TIMEOUT = 0.6
COORDINATOR_ANNOUNCE_TIMEOUT = 1.5

# After a coordinator resigns, that peer should not immediately win the next bully election.
# We implement this as a short epoch-based cooldown (application policy on top of bully).
POST_RESIGN_LEADER_COOLDOWN_EPOCHS = 1


def ts() -> str:
    return datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


def send_msg(sock: socket.socket, obj: dict) -> None:
    sock.sendall((json.dumps(obj) + "\n").encode())


def recv_msg(sock: socket.socket) -> dict | None:
    # Read one NDJSON message from the stream.
    buf = b""
    while True:
        try:
            chunk = sock.recv(4096)
        except socket.timeout:
            return None
        if not chunk:
            return None
        buf += chunk
        while b"\n" in buf:
            line, buf = buf.split(b"\n", 1)
            if not line.strip():
                continue
            try:
                return json.loads(line.decode())
            except json.JSONDecodeError:
                return None


def connect_to(host: str, port: int) -> socket.socket | None:
    for attempt in range(CONNECT_RETRY):
        try:
            return socket.create_connection((host, port), timeout=SOCKET_TIMEOUT)
        except OSError:
            time.sleep(0.1 * (attempt + 1))
    return None


class VectorClock:
    def __init__(self, n: int, my_id: int):
        self.n = n
        self.my_id = my_id
        self.v = [0] * n
        self._lock = threading.Lock()

    def copy(self) -> list[int]:
        with self._lock:
            return list(self.v)

    def tick(self) -> list[int]:
        with self._lock:
            self.v[self.my_id] += 1
            return list(self.v)

    def update_on_receive(self, other: list[int]) -> list[int]:
        with self._lock:
            for i in range(self.n):
                self.v[i] = max(self.v[i], other[i])
            self.v[self.my_id] += 1
            return list(self.v)

    @staticmethod
    def compare(a: list[int], b: list[int]) -> int | None:
        # Return -1 if a happens-before b, +1 if b happens-before a, None if concurrent/equal.
        le_ab = all(x <= y for x, y in zip(a, b))
        le_ba = all(x <= y for x, y in zip(b, a))
        if le_ab and not le_ba:
            return -1
        if le_ba and not le_ab:
            return 1
        return None


@dataclass(frozen=True)
class BuyRequest:
    request_id: str
    buyer_id: int
    product: str
    qty: int
    vector_ts: list[int]
    epoch: int
    received_at: float


class Peer:
    def __init__(
        self,
        peer_id: int,
        host: str,
        port: int,
        roles: dict[str, bool],
        neighbors: list[tuple[int, str, int]],
        log_file: str,
        *,
        resign_after_s: float | None,
        state_dir: str,
    ):
        self.peer_id = peer_id
        self.host = host
        self.port = port
        self.roles = roles  # {"buyer":bool,"seller":bool}
        self.neighbors = neighbors
        self.log_file = log_file
        self.resign_after_s = resign_after_s
        self.state_dir = state_dir

        self.all_peers: dict[int, tuple[str, int]] = {}
        self.n_peers = 0

        self.clock: VectorClock | None = None

        # Coordinator state
        self.epoch = 0
        self.trader_id: int | None = None
        self._coord_lock = threading.Lock()

        # Trader state (only meaningful if self is trader)
        self._is_trader = threading.Event()
        self._trader_lock = threading.Lock()
        self._inventory: dict[str, list[dict[str, Any]]] = {p: [] for p in PRODUCTS}
        self._accounts: dict[int, float] = {}
        # `_processed` is our cheap idempotency layer: any request_id in here must be treated
        # as already applied, even after a crash/re-election (it’s persisted in the snapshot).
        self._processed: set[str] = set()
        self._queue: list[BuyRequest] = []
        self._queue_cv = threading.Condition(self._trader_lock)

        self._trader_thread: threading.Thread | None = None
        self._resign_timer: threading.Timer | None = None
        self._persist_mu = threading.Lock()

        # Local accounting (seller side)
        self._balance_mu = threading.Lock()
        self.balance = 0.0

        # Buyer-side pending results (for async BUY_RESULT delivery)
        self._buy_wait_mu = threading.Lock()
        self._buy_wait_events: dict[str, threading.Event] = {}
        self._buy_wait_results: dict[str, dict] = {}

        # Election coordination
        self._election_mu = threading.Lock()
        self._election_in_progress = False
        self._ok_event: threading.Event | None = None
        self._coord_event: threading.Event | None = None

        # Prevent immediate re-election of a resigning coordinator (per peer local policy state).
        self._ineligible_until_epoch = 0

        self._log(
            f"Peer {self.peer_id} starting — roles={self.roles} neighbours={[n[0] for n in self.neighbors]}"
        )

    def _log(self, msg: str) -> None:
        line = f"{ts()}  [peer {self.peer_id}]  {msg}"
        print(line, flush=True)
        with open(self.log_file, "a") as f:
            f.write(line + "\n")

    # --------------------- server ---------------------

    def start_server(self) -> None:
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind((self.host, self.port))
        srv.listen(64)
        self._log(f"Listening on {self.host}:{self.port}")
        while True:
            conn, _addr = srv.accept()
            threading.Thread(target=self._handle_conn, args=(conn,), daemon=True).start()

    def _handle_conn(self, conn: socket.socket) -> None:
        try:
            try:
                conn.settimeout(SOCKET_TIMEOUT)
            except OSError:
                pass
            msg = recv_msg(conn)
            if msg is None:
                return
            mtype = msg.get("type")
            if mtype is None:
                return

            # Update local clock on any received message with a vector_ts
            vts = msg.get("vector_ts")
            if self.clock is not None and isinstance(vts, list) and len(vts) == self.n_peers:
                self.clock.update_on_receive(vts)

            if mtype == "ELECTION":
                self._handle_election(msg)
            elif mtype == "START_ELECTION":
                self._handle_start_election(msg)
            elif mtype == "OK":
                self._handle_ok(msg)
            elif mtype == "COORDINATOR":
                self._handle_coordinator(msg)
            elif mtype == "TRADER_RESIGN":
                self._handle_trader_resign(msg)
            elif mtype == "DEPOSIT":
                self._handle_deposit(msg)
            elif mtype == "BUY_REQUEST":
                self._handle_buy_request(msg, conn)
            elif mtype == "CREDIT_NOTICE":
                self._handle_credit_notice(msg)
            elif mtype == "BUY_RESULT":
                self._handle_buy_result(msg)
            else:
                self._log(f"Dropping unknown message type: {mtype}")
        except Exception as e:
            self._log(f"Handler error: {e}")
        finally:
            try:
                conn.close()
            except Exception:
                pass

    # --------------------- addressing ---------------------

    def _addr(self, peer_id: int) -> tuple[str | None, int | None]:
        return self.all_peers.get(peer_id, (None, None))

    def _send_to_peer(self, peer_id: int, msg: dict) -> bool:
        host, port = self._addr(peer_id)
        if host is None or port is None:
            return False
        sock = connect_to(host, port)
        if sock is None:
            return False
        try:
            try:
                sock.settimeout(SOCKET_TIMEOUT)
            except OSError:
                pass
            send_msg(sock, msg)
            return True
        finally:
            sock.close()

    def _broadcast(self, msg: dict) -> None:
        for pid in sorted(self.all_peers.keys()):
            if pid == self.peer_id:
                continue
            self._send_to_peer(pid, msg)

    # --------------------- election (bully) ---------------------

    def _remote_start_election(self, peer_id: int, reason: str) -> None:
        # Ask another peer to run `start_election()` locally.
        #
        # This is only used when the highest peer is alive but temporarily ineligible
        # (post-resign cooldown). A raw bully ELECTION message is not sufficient because
        # receivers will reply OK but will not necessarily begin their own election round.
        host, port = self._addr(peer_id)
        if host is None or port is None:
            return
        sock = connect_to(host, port)
        if sock is None:
            return
        try:
            try:
                sock.settimeout(SOCKET_TIMEOUT)
            except OSError:
                pass
            send_msg(
                sock,
                {
                    "type": "START_ELECTION",
                    "from_id": self.peer_id,
                    "reason": reason,
                    "epoch": self.epoch,
                    "vector_ts": self.clock.tick() if self.clock is not None else None,
                },
            )
        finally:
            try:
                sock.close()
            except Exception:
                pass

    def _election_msg(self, mtype: str, **extra: Any) -> dict:
        vts = self.clock.tick() if self.clock is not None else None
        msg = {"type": mtype, "from_id": self.peer_id, "epoch": self.epoch}
        if vts is not None:
            msg["vector_ts"] = vts
        msg.update(extra)
        return msg

    def start_election(self, reason: str) -> None:
        with self._election_mu:
            if self._election_in_progress:
                return
            self._election_in_progress = True
            self._ok_event = threading.Event()
            self._coord_event = threading.Event()

        try:
            self._log(f"Starting election ({reason})")
            higher = [pid for pid in self.all_peers.keys() if pid > self.peer_id]

            for pid in higher:
                self._send_to_peer(pid, self._election_msg("ELECTION"))

            if self._ok_event.wait(timeout=ELECTION_OK_TIMEOUT):
                # Someone higher is alive; wait for coordinator announcement.
                if not self._coord_event.wait(timeout=COORDINATOR_ANNOUNCE_TIMEOUT):
                    # If this happens repeatedly it usually means: some higher peer answered OK
                    # but never followed with a COORDINATOR broadcast (e.g., bug/crash/cooldown).
                    # No coordinator came; allow a retry.
                    with self._election_mu:
                        self._election_in_progress = False
                    self.start_election(reason="coord_timeout")
                return

            # No OK ⇒ we are the new coordinator.
            with self._coord_lock:
                cur_epoch = self.epoch
            if cur_epoch < self._ineligible_until_epoch:
                self._log(
                    f"Would win bully election now, but I am cooling down after resignation "
                    f"(epoch {cur_epoch} < {self._ineligible_until_epoch}); delegating election"
                )
                # Delegate bully to the next-highest peer. This avoids election mutex storms
                # when many peers simultaneously try to start elections after a resign.
                lower = [pid for pid in self.all_peers.keys() if pid < self.peer_id]
                if lower:
                    delegate = max(lower)
                    threading.Thread(
                        target=self._remote_start_election,
                        args=(delegate, "delegated_from_cooldown"),
                        daemon=True,
                    ).start()
                return

            self.become_trader()
        finally:
            with self._election_mu:
                self._election_in_progress = False

    def _handle_election(self, msg: dict) -> None:
        their_epoch = int(msg.get("epoch", 0))
        with self._coord_lock:
            self.epoch = max(self.epoch, their_epoch)
            cur_epoch = self.epoch
            ineligible_until = self._ineligible_until_epoch
        from_id = int(msg.get("from_id", -1))
        if from_id < 0:
            return
        # Reply OK only if we are higher *and* eligible to become coordinator.
        # A resigning highest peer may still be "up" during cooldown; sending OK here
        # would stall the lower initiator waiting for a COORDINATOR that will never come.
        if self.peer_id > from_id and cur_epoch >= ineligible_until:
            self._send_to_peer(from_id, self._election_msg("OK"))
            # Bully algorithm: a higher peer that receives an ELECTION should run its own
            # election, so the system converges on a coordinator announcement.
            threading.Thread(target=self.start_election, args=("received_ELECTION",), daemon=True).start()

    def _handle_start_election(self, msg: dict) -> None:
        their_epoch = int(msg.get("epoch", 0))
        with self._coord_lock:
            self.epoch = max(self.epoch, their_epoch)
        reason = str(msg.get("reason") or "remote_start")
        threading.Thread(target=self.start_election, args=(reason,), daemon=True).start()

    def _handle_ok(self, _msg: dict) -> None:
        with self._election_mu:
            ev = self._ok_event
        if isinstance(ev, threading.Event):
            ev.set()

    def _handle_coordinator(self, msg: dict) -> None:
        trader_id = int(msg.get("trader_id", -1))
        new_epoch = int(msg.get("epoch", 0))
        if trader_id < 0:
            return
        with self._coord_lock:
            if new_epoch < self.epoch:
                return
            self.epoch = new_epoch
            self.trader_id = trader_id

        with self._election_mu:
            ev = self._coord_event
        if isinstance(ev, threading.Event):
            ev.set()

        if trader_id == self.peer_id:
            self._set_trader_mode()
        else:
            self._unset_trader_mode()
            self._log(f"Dear buyers and sellers, My ID is {trader_id}, and I am the new coordinator (epoch={self.epoch})")

    def become_trader(self) -> None:
        with self._coord_lock:
            self.epoch += 1
            self.trader_id = self.peer_id
        self._log(f"Becoming coordinator (epoch={self.epoch})")
        # New coordinators always load state from disk. This is what keeps inventory,
        # seller balances, and any queued buys consistent across resignations.
        self._load_state_from_disk()
        self._set_trader_mode()
        self._broadcast({"type": "COORDINATOR", "trader_id": self.peer_id, "epoch": self.epoch, "vector_ts": self.clock.tick()})

    def resign_trader(self) -> None:
        with self._coord_lock:
            if self.trader_id != self.peer_id:
                return
            epoch = self.epoch
        self._log("Trader resigning")
        # Snapshot before stepping down so the next coordinator can resume with minimal loss.
        self._persist_state_snapshot()
        self._broadcast({"type": "TRADER_RESIGN", "trader_id": self.peer_id, "epoch": epoch, "vector_ts": self.clock.tick()})
        self._unset_trader_mode()
        # Application policy: resigning coordinator should not immediately win the next election.
        # Cooldown is expressed in terms of post-resign coordinator epochs.
        self._ineligible_until_epoch = epoch + 1 + POST_RESIGN_LEADER_COOLDOWN_EPOCHS
        self._log(f"Post-resign cooldown: ineligible to become coordinator until epoch {self._ineligible_until_epoch}")
        # The resigning peer kicks off the post-resign bully process once.
        threading.Thread(target=self.start_election, args=("trader_resigned",), daemon=True).start()

    def _handle_trader_resign(self, msg: dict) -> None:
        trader_id = int(msg.get("trader_id", -1))
        epoch = int(msg.get("epoch", 0))
        with self._coord_lock:
            if epoch < self.epoch:
                return
            # Ignore stale resignations for a coordinator we are not currently tracking.
            if self.trader_id is not None and self.trader_id != trader_id:
                return
            self._log(f"Trader {trader_id} resigned; awaiting new coordinator (epoch={epoch})")
            # Clear coordinator pointer locally until a new COORDINATOR arrives.
            self.trader_id = None
        # Everyone learns the resigning peer should cool down (local policy).
        if trader_id == self.peer_id:
            self._ineligible_until_epoch = epoch + 1 + POST_RESIGN_LEADER_COOLDOWN_EPOCHS

    # --------------------- trader mode + persistence ---------------------

    def _state_paths(self) -> tuple[str, str]:
        os.makedirs(self.state_dir, exist_ok=True)
        snap = os.path.join(self.state_dir, "trader_snapshot.json")
        journal = os.path.join(self.state_dir, "trader_journal.jsonl")
        return snap, journal

    def _persist_state_snapshot(self) -> None:
        snap, _journal = self._state_paths()
        with self._trader_lock:
            data = {
                "epoch": self.epoch,
                "trader_id": self.trader_id,
                "inventory": self._inventory,
                "accounts": self._accounts,
                "processed": sorted(self._processed),
                "pending_queue": [
                    {
                        "request_id": r.request_id,
                        "buyer_id": r.buyer_id,
                        "product": r.product,
                        "qty": r.qty,
                        "vector_ts": r.vector_ts,
                        "epoch": r.epoch,
                        "received_at": r.received_at,
                    }
                    for r in self._queue
                ],
            }
        with self._persist_mu:
            os.makedirs(os.path.dirname(snap), exist_ok=True)
            tmp = f"{snap}.{self.peer_id}.tmp"
            with open(tmp, "w") as f:
                json.dump(data, f)
            # Atomic replace avoids partially-written snapshots if we crash mid-write.
            os.replace(tmp, snap)

    def _append_journal(self, event: dict) -> None:
        _snap, journal = self._state_paths()
        # Journal is a human-auditable trail (useful for debugging) but the snapshot is the
        # authoritative recovery source on startup.
        with open(journal, "a") as f:
            f.write(json.dumps(event) + "\n")

    def _load_state_from_disk(self) -> None:
        snap, _journal = self._state_paths()
        if not os.path.isfile(snap):
            return
        try:
            with open(snap, "r") as f:
                data = json.load(f)
            with self._trader_lock:
                self._inventory = data.get("inventory", {p: [] for p in PRODUCTS})
                self._accounts = {int(k): float(v) for k, v in data.get("accounts", {}).items()}
                self._processed = set(data.get("processed", []))
                pq = data.get("pending_queue", [])
                self._queue = []
                for r in pq:
                    try:
                        self._queue.append(
                            BuyRequest(
                                request_id=str(r["request_id"]),
                                buyer_id=int(r["buyer_id"]),
                                product=str(r["product"]),
                                qty=int(r["qty"]),
                                vector_ts=list(r["vector_ts"]),
                                epoch=int(r["epoch"]),
                                received_at=float(r.get("received_at", time.perf_counter())),
                            )
                        )
                    except Exception:
                        continue
                if self._queue:
                    try:
                        self._queue_cv.notify_all()
                    except Exception:
                        pass
        except Exception as e:
            self._log(f"State load failed: {e}")

    def _set_trader_mode(self) -> None:
        start_worker = not self._is_trader.is_set()
        self._is_trader.set()
        if start_worker:
            self._trader_thread = threading.Thread(target=self._trader_loop, daemon=True)
            self._trader_thread.start()

        # (Re)arm resignation timer every time we enter coordinator mode.
        # Previously we returned early if already trader, which prevented resign-after
        # from firing on subsequent elections.
        if self.resign_after_s and self.resign_after_s > 0:
            if self._resign_timer is not None:
                try:
                    self._resign_timer.cancel()
                except Exception:
                    pass
            self._resign_timer = threading.Timer(self.resign_after_s, self.resign_trader)
            self._resign_timer.daemon = True
            self._resign_timer.start()

    def _unset_trader_mode(self) -> None:
        self._is_trader.clear()
        if self._resign_timer is not None:
            try:
                self._resign_timer.cancel()
            except Exception:
                pass
            self._resign_timer = None

    # --------------------- trading protocol ---------------------

    def _ensure_trader(self) -> int | None:
        with self._coord_lock:
            return self.trader_id

    def _handle_deposit(self, msg: dict) -> None:
        if not self._is_trader.is_set():
            return
        seller_id = int(msg.get("seller_id", -1))
        product = msg.get("product")
        qty = int(msg.get("qty", 0))
        request_id = msg.get("request_id")
        epoch = int(msg.get("epoch", 0))
        if epoch != self.epoch:
            return
        if seller_id < 0 or product not in PRODUCTS or qty <= 0 or not request_id:
            return

        with self._trader_lock:
            if request_id in self._processed:
                return
            self._processed.add(request_id)
            lot = {"seller_id": seller_id, "qty_remaining": qty, "unit_price": PRICES[product]}
            self._inventory[product].append(lot)
            self._append_journal({"type": "DEPOSIT_APPLIED", "request_id": request_id, "epoch": self.epoch, "lot": lot})
        self._persist_state_snapshot()
        self._log(f"Deposit accepted: seller={seller_id} product={product} qty={qty}")

    def _handle_buy_request(self, msg: dict, conn: socket.socket) -> None:
        if not self._is_trader.is_set():
            return
        buyer_id = int(msg.get("buyer_id", -1))
        product = msg.get("product")
        qty = int(msg.get("qty", 0))
        request_id = msg.get("request_id")
        epoch = int(msg.get("epoch", 0))
        vts = msg.get("vector_ts")
        if epoch != self.epoch:
            return
        if buyer_id < 0 or product not in PRODUCTS or qty <= 0 or not request_id:
            return
        if not isinstance(vts, list) or len(vts) != self.n_peers:
            return

        with self._trader_lock:
            if request_id in self._processed:
                # Idempotent response for duplicates: return current fail/ok is not tracked;
                # treat as no-op.
                send_msg(conn, {"type": "BUY_RESULT", "buyer_id": buyer_id, "request_id": request_id, "status": "duplicate", "filled_qty": 0, "lots_used": [], "epoch": self.epoch})
                return
            br = BuyRequest(
                request_id=request_id,
                buyer_id=buyer_id,
                product=product,
                qty=qty,
                vector_ts=list(vts),
                epoch=epoch,
                received_at=time.perf_counter(),
            )
            self._queue.append(br)
            self._queue_cv.notify()
            self._append_journal(
                {
                    "type": "BUY_ENQUEUED",
                    "request_id": request_id,
                    "buyer_id": buyer_id,
                    "product": product,
                    "qty": qty,
                    "vector_ts": list(vts),
                    "epoch": self.epoch,
                }
            )
        self._persist_state_snapshot()

        # We keep a short-lived synchronous path (wait + reply on this connection) so the
        # "client sees a response time" measurement is straightforward.
        result = self._wait_for_buy_result(request_id, timeout_s=SOCKET_TIMEOUT)
        if result is None:
            send_msg(conn, {"type": "BUY_RESULT", "buyer_id": buyer_id, "request_id": request_id, "status": "timeout", "filled_qty": 0, "lots_used": [], "epoch": self.epoch})
        else:
            send_msg(conn, result)

    def _wait_for_buy_result(self, request_id: str, timeout_s: float) -> dict | None:
        # Simplest: busy wait on processed set + a result cache
        deadline = time.time() + timeout_s
        while time.time() < deadline:
            with self._trader_lock:
                res = getattr(self, "_result_cache", {}).get(request_id)
                if res is not None:
                    return res
            time.sleep(0.01)
        return None

    def _trader_loop(self) -> None:
        self._result_cache: dict[str, dict] = {}
        while self._is_trader.is_set():
            with self._trader_lock:
                if not self._queue:
                    self._queue_cv.wait(timeout=0.2)
                    continue
                # Select next request by partial order + deterministic tie-break.
                idx = self._select_next_request_index(self._queue)
                req = self._queue.pop(idx)

            res = self._process_buy(req)
            with self._trader_lock:
                self._result_cache[req.request_id] = res
            self._persist_state_snapshot()

            # Also push result asynchronously to the buyer so pending sales can complete
            # even if the original BUY_REQUEST connection is gone (e.g., during re-election).
            self._send_to_peer(req.buyer_id, {**res, "vector_ts": self.clock.tick()})

    def _select_next_request_index(self, queue: list[BuyRequest]) -> int:
        def key(r: BuyRequest) -> tuple:
            return (sum(r.vector_ts), r.buyer_id, r.request_id)

        # Fairness rule:
        # - If one request causally happened-before another, it goes first.
        # - If two requests are concurrent, we use a deterministic tie-break so all traders
        #   (after recovery) will make the same choice given the same queued set.
        best_idx = 0
        best = queue[0]
        for i in range(1, len(queue)):
            cand = queue[i]
            cmp = VectorClock.compare(cand.vector_ts, best.vector_ts)
            if cmp == -1:
                best = cand
                best_idx = i
            elif cmp is None:
                if key(cand) < key(best):
                    best = cand
                    best_idx = i
        return best_idx

    def _process_buy(self, req: BuyRequest) -> dict:
        start = time.perf_counter()
        lots_used: list[dict[str, Any]] = []
        filled = 0
        revenue = 0.0
        credit_notices: list[dict[str, Any]] = []

        with self._trader_lock:
            if req.request_id in self._processed:
                return {"type": "BUY_RESULT", "buyer_id": req.buyer_id, "request_id": req.request_id, "status": "duplicate", "filled_qty": 0, "lots_used": [], "epoch": self.epoch}

            remaining = req.qty
            lots = self._inventory[req.product]
            while remaining > 0 and lots:
                lot = lots[0]
                take = min(remaining, int(lot["qty_remaining"]))
                if take <= 0:
                    lots.pop(0)
                    continue
                lot["qty_remaining"] -= take
                remaining -= take
                filled += take
                price = float(lot["unit_price"]) * take
                seller_id = int(lot["seller_id"])
                commission = price * COMMISSION_RATE
                credit = price - commission
                revenue += price
                self._accounts[seller_id] = float(self._accounts.get(seller_id, 0.0)) + credit
                lots_used.append({"seller_id": seller_id, "qty": take, "unit_price": lot["unit_price"]})
                credit_notices.append(
                    {
                        "type": "CREDIT_NOTICE",
                        "seller_id": seller_id,
                        "amount": round(credit, 6),
                        "sale_id": f"{req.request_id}:{len(lots_used)}",
                        "epoch": self.epoch,
                        "vector_ts": self.clock.tick(),
                    }
                )
                if lot["qty_remaining"] <= 0:
                    lots.pop(0)

            status = "ok" if filled == req.qty else ("partial" if filled > 0 else "fail")
            self._processed.add(req.request_id)
            self._append_journal(
                {
                    "type": "BUY_APPLIED",
                    "request_id": req.request_id,
                    "buyer_id": req.buyer_id,
                    "product": req.product,
                    "qty": req.qty,
                    "filled_qty": filled,
                    "lots_used": lots_used,
                    "epoch": self.epoch,
                }
            )

        for notice in credit_notices:
            self._send_to_peer(int(notice["seller_id"]), notice)

        elapsed_ms = (time.perf_counter() - start) * 1000
        self._log(f"Processed buy_request buyer={req.buyer_id} product={req.product} qty={req.qty} filled={filled} status={status}")
        # Machine-readable timing for experiments
        print(
            f"TIMING peer={req.buyer_id} req={req.request_id} product={req.product} buy_ms={elapsed_ms:.3f} filled={filled} status={status} epoch={self.epoch}",
            flush=True,
        )
        return {
            "type": "BUY_RESULT",
            "buyer_id": req.buyer_id,
            "request_id": req.request_id,
            "status": status,
            "filled_qty": filled,
            "lots_used": lots_used,
            "epoch": self.epoch,
        }

    def _handle_credit_notice(self, msg: dict) -> None:
        seller_id = int(msg.get("seller_id", -1))
        if seller_id != self.peer_id:
            return
        epoch = int(msg.get("epoch", 0))
        amount = float(msg.get("amount", 0.0))
        sale_id = msg.get("sale_id")
        if epoch != self.epoch or not sale_id:
            return
        with self._balance_mu:
            self.balance += amount
            bal = self.balance
        self._log(f"Credited {amount:.2f} for sale {sale_id}. Balance={bal:.2f}")

    def _handle_buy_result(self, msg: dict) -> None:
        buyer_id = int(msg.get("buyer_id", -1))
        if buyer_id != self.peer_id:
            return
        request_id = msg.get("request_id")
        if not request_id:
            return
        with self._buy_wait_mu:
            self._buy_wait_results[str(request_id)] = msg
            ev = self._buy_wait_events.get(str(request_id))
        if ev is not None:
            ev.set()

    # --------------------- client loops ---------------------

    def seller_loop(self) -> None:
        while True:
            trader = self._ensure_trader()
            if trader is None or trader == self.peer_id:
                time.sleep(0.2)
                continue

            product = random.choice(PRODUCTS)
            qty = random.randint(1, 5)
            req_id = f"dep-{self.peer_id}-{int(time.time()*1000)}-{random.randint(0,9999)}"
            msg = {
                "type": "DEPOSIT",
                "seller_id": self.peer_id,
                "product": product,
                "qty": qty,
                "unit_price": PRICES[product],
                "request_id": req_id,
                "epoch": self.epoch,
                "vector_ts": self.clock.tick(),
            }
            if not self._send_to_peer(trader, msg):
                threading.Thread(target=self.start_election, args=("deposit_failed",), daemon=True).start()
            else:
                self._log(f"Deposited {qty} {product} with trader {trader}")

            time.sleep(random.uniform(0.8, 2.0))

    def buyer_loop(self, n_requests: int) -> None:
        completed = 0
        attempt = 0
        while completed < n_requests:
            i = completed
            trader = self._ensure_trader()
            if trader is None or trader == self.peer_id:
                time.sleep(0.2)
                continue
            product = random.choice(PRODUCTS)
            qty = random.randint(1, 3)
            req_id = f"buy-{self.peer_id}-{int(time.time()*1000)}-{i}-{attempt}"
            msg = {
                "type": "BUY_REQUEST",
                "buyer_id": self.peer_id,
                "product": product,
                "qty": qty,
                "request_id": req_id,
                "epoch": self.epoch,
                "vector_ts": self.clock.tick(),
            }

            ev = threading.Event()
            with self._buy_wait_mu:
                self._buy_wait_events[req_id] = ev

            t0 = time.perf_counter()
            sock = connect_to(*self._addr(trader))
            if sock is not None:
                try:
                    try:
                        sock.settimeout(SOCKET_TIMEOUT)
                    except OSError:
                        pass
                    send_msg(sock, msg)
                    _ = recv_msg(sock)  # trader may respond inline; we rely on async BUY_RESULT
                finally:
                    sock.close()
            else:
                threading.Thread(target=self.start_election, args=("buy_connect_failed",), daemon=True).start()

            got = ev.wait(timeout=SOCKET_TIMEOUT + 3.0)
            elapsed_ms = (time.perf_counter() - t0) * 1000
            with self._buy_wait_mu:
                res = self._buy_wait_results.pop(req_id, None)
                self._buy_wait_events.pop(req_id, None)

            status = res.get("status") if isinstance(res, dict) else ("timeout" if not got else "no_response")
            filled = res.get("filled_qty") if isinstance(res, dict) else 0
            self._log(f"{ts()} bought {product} x{filled}/{qty} via trader {trader} status={status}")
            print(f"CLIENT_TIMING peer={self.peer_id} i={i} product={product} qty={qty} client_ms={elapsed_ms:.3f} status={status} epoch={self.epoch}", flush=True)
            completed += 1
            attempt += 1

    # --------------------- entry point ---------------------

    def run(self, all_peers: dict[int, tuple[str, int]], n_requests: int) -> None:
        self.all_peers = all_peers
        self.n_peers = len(all_peers)
        self.clock = VectorClock(self.n_peers, self.peer_id)

        threading.Thread(target=self.start_server, daemon=True).start()
        time.sleep(0.3)

        # Initial election
        threading.Thread(target=self.start_election, args=("startup",), daemon=True).start()

        # Client roles (trader never buys/sells)
        if self.roles.get("seller", False):
            threading.Thread(target=self.seller_loop, daemon=True).start()
        if self.roles.get("buyer", False):
            # Run buyers off the main thread: once `buyer_loop` completes, we still need the
            # process to stay alive so this peer can participate in elections / receive
            # `TRADER_RESIGN` + coordinator announcements.
            threading.Thread(target=self.buyer_loop, args=(n_requests,), daemon=False).start()

        while True:
            time.sleep(60)


def main() -> None:
    config = json.loads(sys.stdin.readline())
    peer_id = int(config["peer_id"])
    host = config["host"]
    port = int(config["port"])
    roles = config.get("roles") or {"buyer": config.get("role") == "buyer", "seller": config.get("role") == "seller"}
    neighbors = [tuple(n) for n in config["neighbors"]]
    log_file = config["log_file"]
    all_peers = {int(k): tuple(v) for k, v in config["all_peers"].items()}
    n_requests = int(config.get("n_requests", 0))
    resign_after_s = config.get("resign_after_s")
    state_dir = config.get("state_dir") or os.path.join(os.path.dirname(__file__), "state")

    p = Peer(
        peer_id,
        host,
        port,
        roles,
        neighbors,
        log_file,
        resign_after_s=float(resign_after_s) if resign_after_s is not None else None,
        state_dir=state_dir,
    )
    p.run(all_peers, n_requests=n_requests)


if __name__ == "__main__":
    main()
