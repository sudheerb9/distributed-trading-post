# warehouse.py
#
# The central database / warehouse process. There is exactly one warehouse in the
# system. Traders forward BUY (decrement) and SELL (increment) operations here.
#
# Concurrency model
# -----------------
# - One server thread accepts TCP connections; one handler thread per connection.
# - One Lock per product so buy/sell on different products don't serialize.
# - One small Lock around the trader subscriber list so we can iterate safely while
#   it gets mutated by SUBSCRIBE/UNSUBSCRIBE.
# - Cache invalidations are pushed asynchronously from a background thread fed by a
#   Queue, so a slow/dead trader can never stall a foreground buy/sell.
#
# Persistence: the inventory file is rewritten atomically after every committed change.
# Plus an idempotency log: every successful buy/sell records its request_id and the
# response. A retried request (e.g. a peer that timed out and retried at another
# trader after failover) returns the same answer instead of double-applying.

from __future__ import annotations

import json
import os
import queue
import socket
import sys
import threading
import time
from collections import OrderedDict
from config import PRODUCTS, SystemConfig, Endpoint, event_timestamp
from messaging import recv_msg, send_msg, fire_and_forget, disable_time_wait
from ledger_ops import replay_inventory, totals_from_ledger, sorted_ledger


IDEMPOTENCY_CACHE_SIZE = 4096


class Warehouse:
    def __init__(self, cfg: SystemConfig):
        self.cfg = cfg
        self.host = cfg.warehouse.host
        self.port = cfg.warehouse.port
        self.state_dir = cfg.state_dir or os.path.join(os.path.dirname(__file__), "state")
        self.log_dir = cfg.log_dir or os.path.join(os.path.dirname(__file__), "logs")
        os.makedirs(self.state_dir, exist_ok=True)
        os.makedirs(self.log_dir, exist_ok=True)
        self.inv_path = os.path.join(self.state_dir, "warehouse_inventory.json")
        self.log_path = os.path.join(self.log_dir, "warehouse.txt")

        # Initial inventory: empty for every product. Sellers will deposit goods.
        self.inventory: dict[str, int] = {p: 0 for p in PRODUCTS}
        # version per product, monotonically increasing on every committed mutation.
        self.versions: dict[str, int] = {p: 0 for p in PRODUCTS}
        self.product_locks: dict[str, threading.Lock] = {p: threading.Lock() for p in PRODUCTS}

        # Subscribed traders → endpoint. We push WH_INVALIDATE messages here after each commit.
        self.subscribers: dict[int, Endpoint] = {}
        self.sub_lock = threading.Lock()

        # Serializes the persist-then-rename so concurrent product-lock holders never
        # race on .tmp. Inventory writes are tiny so this isn't a meaningful bottleneck.
        self.persist_lock = threading.Lock()

        # Idempotency: request_id → cached response dict.
        self.processed: "OrderedDict[str, dict]" = OrderedDict()
        self.proc_lock = threading.Lock()

        # Stats: total goods shipped, broken down by trader for tracing.
        self.stats_lock = threading.Lock()
        self.shipped_total = 0           # total qty of "ok" buy fulfillments
        self.deposited_total = 0
        self.buy_attempts = 0            # WH_BUY messages we received
        self.buy_oversold = 0            # WH_BUY messages we had to reject for lack of inventory
        # Per-second accounting helps the throughput plot.
        self.shipped_timeline: list[tuple[float, int]] = []  # (wall_time, qty)

        # Lamport clock + append-only ledger (total order: lc, then issuer, then request_id).
        # Each committed buy/sell (incl. oversold buys) appends one record; warehouse remains
        # authoritative on inventory; traders merge + replay for eventual cache view.
        self.lamport_lock = threading.Lock()
        self.lamport = 0
        self.ledger_lock = threading.Lock()
        self.ledger: list[dict] = []

        # Async invalidation queue
        self.invq: "queue.Queue[dict | None]" = queue.Queue()

        self._stop = threading.Event()
        self._load_state()

    # ---- logging ----

    def _log(self, msg: str) -> None:
        line = f"{event_timestamp()} [warehouse] {msg}"
        print(line, flush=True)
        try:
            with open(self.log_path, "a") as f:
                f.write(line + "\n")
        except OSError:
            pass

    # ---- persistence ----

    def _persist(self) -> None:
        # Atomic rewrite. The state file is small enough that this is cheap.
        # Held under persist_lock so concurrent writers don't race on the .tmp file.
        with self.persist_lock:
            data = {
                "inventory": dict(self.inventory),
                "versions": dict(self.versions),
                "shipped_total": self.shipped_total,
                "deposited_total": self.deposited_total,
                "ledger": list(self.ledger),
                "lamport": self.lamport,
            }
            tmp = f"{self.inv_path}.{os.getpid()}.tmp"
            with open(tmp, "w") as f:
                json.dump(data, f)
            os.replace(tmp, self.inv_path)

    def _load_state(self) -> None:
        if not os.path.isfile(self.inv_path):
            return
        try:
            with open(self.inv_path, "r") as f:
                data = json.load(f)
            led = data.get("ledger")
            if isinstance(led, list) and led:
                self.ledger = led
                self.lamport = int(data.get("lamport", max(int(e["lc"]) for e in led)))
                self._rebuild_from_ledger()
            else:
                self.inventory.update({k: int(v) for k, v in data.get("inventory", {}).items()})
                self.versions.update({k: int(v) for k, v in data.get("versions", {}).items()})
                self.shipped_total = int(data.get("shipped_total", self.shipped_total))
                self.deposited_total = int(data.get("deposited_total", self.deposited_total))
        except (OSError, json.JSONDecodeError, ValueError) as e:
            self._log(f"State load failed (starting fresh): {e}")

    def _rebuild_from_ledger(self) -> None:
        inv, ver = replay_inventory(self.ledger, PRODUCTS)
        self.inventory.update(inv)
        self.versions.update(ver)
        st, dt = totals_from_ledger(self.ledger)
        self.shipped_total = st
        self.deposited_total = dt

    def _tick_lamport(self, remote: int | None) -> int:
        with self.lamport_lock:
            r = int(remote or 0)
            self.lamport = max(self.lamport, r) + 1
            return self.lamport

    # ---- idempotency cache ----

    def _seen(self, request_id: str) -> dict | None:
        with self.proc_lock:
            res = self.processed.get(request_id)
            if res is not None:
                # LRU touch
                self.processed.move_to_end(request_id)
            return res

    def _remember(self, request_id: str, response: dict) -> None:
        with self.proc_lock:
            self.processed[request_id] = response
            self.processed.move_to_end(request_id)
            while len(self.processed) > IDEMPOTENCY_CACHE_SIZE:
                self.processed.popitem(last=False)

    # ---- subscriber management + invalidation ----

    def _subscribe(self, trader_id: int, host: str, port: int) -> None:
        with self.sub_lock:
            self.subscribers[int(trader_id)] = Endpoint(host=host, port=int(port))
        self._log(f"Trader {trader_id} subscribed at {host}:{port}")
        # Send a full snapshot so the new subscriber starts with consistent state.
        with self.ledger_lock:
            led = sorted_ledger(list(self.ledger))
        with self.lamport_lock:
            lp = self.lamport
        snap = {
            "type": "WH_INVALIDATE",
            "snapshot": True,
            "inventory": dict(self.inventory),
            "versions": dict(self.versions),
            "ledger": led,
            "lamport": lp,
        }
        self.invq.put({"target_trader_id": int(trader_id), "msg": snap})

    def _unsubscribe(self, trader_id: int) -> None:
        with self.sub_lock:
            if int(trader_id) in self.subscribers:
                del self.subscribers[int(trader_id)]
                self._log(f"Trader {trader_id} unsubscribed")

    def _enqueue_invalidate(self, product: str, ledger_entry: dict | None) -> None:
        # Snapshot the values after mutation (caller already updated inventory under the product lock).
        msg = {
            "type": "WH_INVALIDATE",
            "snapshot": False,
            "product": product,
            "qty": self.inventory[product],
            "version": self.versions[product],
            "ledger_entry": ledger_entry,
        }
        self.invq.put({"target_trader_id": None, "msg": msg})

    def _reset_measurement_baseline(self) -> None:
        """Used by measure.py after warmup: zero inventory + stats + ledger so the timed
        window starts from the same empty shelves in every mode (fair B1/B2/B3).

        Hold all product locks first so no buy/sell can commit mid-reset; persist before
        releasing so on-disk state cannot show mismatched inventory vs counters."""
        locks = [self.product_locks[p] for p in sorted(self.product_locks.keys())]
        for lk in locks:
            lk.acquire()
        inv_snap: dict[str, int] = {}
        ver_snap: dict[str, int] = {}
        led_snap: list[dict] = []
        lp_snap = 0
        try:
            for p in PRODUCTS:
                self.inventory[p] = 0
                self.versions[p] = 0
            with self.stats_lock:
                self.shipped_total = 0
                self.deposited_total = 0
                self.buy_attempts = 0
                self.buy_oversold = 0
                self.shipped_timeline.clear()
            with self.ledger_lock:
                self.ledger.clear()
                led_snap = sorted_ledger(list(self.ledger))
            with self.lamport_lock:
                self.lamport = 0
                lp_snap = self.lamport
            with self.proc_lock:
                self.processed.clear()
            inv_snap = dict(self.inventory)
            ver_snap = dict(self.versions)
            self._persist()
        finally:
            for lk in reversed(locks):
                lk.release()
        snap = {
            "type": "WH_INVALIDATE",
            "snapshot": True,
            "inventory": inv_snap,
            "versions": ver_snap,
            "ledger": led_snap,
            "lamport": lp_snap,
        }
        self.invq.put({"target_trader_id": None, "msg": snap})
        self._log("Measurement baseline reset (empty inventory, cleared ledger/stats)")

    def _invalidation_loop(self) -> None:
        while not self._stop.is_set():
            item = self.invq.get()
            if item is None:
                return
            msg = item["msg"]
            target = item["target_trader_id"]
            with self.sub_lock:
                if target is not None:
                    targets = [(target, self.subscribers.get(target))]
                else:
                    targets = list(self.subscribers.items())
            for tid, ep in targets:
                if ep is None:
                    continue
                # Best-effort. If the trader is too busy to accept right now we just drop
                # this invalidate — the next one will catch it up. We deliberately do NOT
                # unsubscribe here; only an explicit WH_UNSUBSCRIBE removes a subscriber.
                # (Auto-unsubscribing under load was previously turning transient back-
                # pressure into permanent cache staleness.)
                fire_and_forget(ep.host, ep.port, msg, timeout=0.5)

    # ---- core operations ----

    def _do_buy(
        self, request_id: str, product: str, qty: int, trader_id: int, remote_lamport: int | None,
    ) -> dict:
        cached = self._seen(request_id)
        if cached is not None:
            return cached
        if product not in self.product_locks or qty <= 0:
            resp = {"type": "WH_RESULT", "request_id": request_id, "op": "buy", "status": "bad_request",
                    "filled_qty": 0, "available": 0}
            self._remember(request_id, resp)
            return resp

        with self.product_locks[product]:
            cached = self._seen(request_id)
            if cached is not None:
                return cached

            lc = self._tick_lamport(remote_lamport)
            available = self.inventory[product]
            if available >= qty:
                self.inventory[product] = available - qty
                self.versions[product] += 1
                with self.stats_lock:
                    self.shipped_total += qty
                    self.buy_attempts += 1
                    self.shipped_timeline.append((time.time(), qty))
                ledger_entry = {
                    "lc": lc,
                    "issuer": trader_id,
                    "request_id": request_id,
                    "op": "buy",
                    "product": product,
                    "qty_req": qty,
                    "status": "ok",
                    "filled_qty": qty,
                }
                with self.ledger_lock:
                    self.ledger.append(ledger_entry)
                self._enqueue_invalidate(product, ledger_entry)
                self._persist()
                self._log(
                    f"Warehouse shipped {qty} {product.title()} for trader {trader_id} "
                    f"(request_id={request_id}, remaining_in_warehouse={self.inventory[product]})"
                )
                resp = {
                    "type": "WH_RESULT",
                    "request_id": request_id,
                    "op": "buy",
                    "status": "ok",
                    "filled_qty": qty,
                    "available": self.inventory[product],
                    "version": self.versions[product],
                    "ledger_lc": lc,
                    "ledger_entry": ledger_entry,
                }
            else:
                with self.stats_lock:
                    self.buy_attempts += 1
                    self.buy_oversold += 1
                ledger_entry = {
                    "lc": lc,
                    "issuer": trader_id,
                    "request_id": request_id,
                    "op": "buy",
                    "product": product,
                    "qty_req": qty,
                    "status": "oversold",
                    "filled_qty": 0,
                }
                with self.ledger_lock:
                    self.ledger.append(ledger_entry)
                self._enqueue_invalidate(product, ledger_entry)
                self._persist()
                self._log(
                    f"Warehouse rejected buy request because inventory was oversold "
                    f"(request_id={request_id} trader={trader_id} product={product.title()} "
                    f"requested={qty} available={available})"
                )
                resp = {
                    "type": "WH_RESULT",
                    "request_id": request_id,
                    "op": "buy",
                    "status": "oversold",
                    "filled_qty": 0,
                    "available": available,
                    "version": self.versions[product],
                    "ledger_lc": lc,
                    "ledger_entry": ledger_entry,
                }
            self._remember(request_id, resp)
            return resp

    def _do_sell(
        self,
        request_id: str,
        product: str,
        qty: int,
        seller_id: int,
        trader_id: int,
        remote_lamport: int | None,
    ) -> dict:
        cached = self._seen(request_id)
        if cached is not None:
            return cached
        if product not in self.product_locks or qty <= 0:
            resp = {"type": "WH_RESULT", "request_id": request_id, "op": "sell", "status": "bad_request",
                    "available": 0}
            self._remember(request_id, resp)
            return resp
        with self.product_locks[product]:
            cached = self._seen(request_id)
            if cached is not None:
                return cached
            lc = self._tick_lamport(remote_lamport)
            self.inventory[product] = self.inventory[product] + qty
            self.versions[product] += 1
            with self.stats_lock:
                self.deposited_total += qty
            ledger_entry = {
                "lc": lc,
                "issuer": trader_id,
                "request_id": request_id,
                "op": "sell",
                "product": product,
                "qty_req": qty,
                "status": "ok",
                "filled_qty": qty,
            }
            with self.ledger_lock:
                self.ledger.append(ledger_entry)
            self._enqueue_invalidate(product, ledger_entry)
            self._persist()
            self._log(
                f"Warehouse stocked {qty} {product.title()} from seller {seller_id} "
                f"(via trader {trader_id}, request_id={request_id}, new_total={self.inventory[product]})"
            )
            resp = {
                "type": "WH_RESULT",
                "request_id": request_id,
                "op": "sell",
                "status": "ok",
                "available": self.inventory[product],
                "version": self.versions[product],
                "ledger_lc": lc,
                "ledger_entry": ledger_entry,
            }
            self._remember(request_id, resp)
            return resp

    # ---- handlers ----

    def _handle_conn(self, conn: socket.socket) -> None:
        try:
            try:
                conn.settimeout(5.0)
            except OSError:
                pass
            msg = recv_msg(conn)
            if not isinstance(msg, dict):
                return
            mtype = msg.get("type")
            if mtype == "WH_BUY":
                rl = msg.get("lamport")
                remote_lp = int(rl) if rl is not None else None
                resp = self._do_buy(
                    request_id=str(msg.get("request_id")),
                    product=str(msg.get("product")),
                    qty=int(msg.get("qty", 0)),
                    trader_id=int(msg.get("trader_id", -1)),
                    remote_lamport=remote_lp,
                )
                send_msg(conn, resp)
            elif mtype == "WH_SELL":
                rl = msg.get("lamport")
                remote_lp = int(rl) if rl is not None else None
                resp = self._do_sell(
                    request_id=str(msg.get("request_id")),
                    product=str(msg.get("product")),
                    qty=int(msg.get("qty", 0)),
                    seller_id=int(msg.get("seller_id", -1)),
                    trader_id=int(msg.get("trader_id", -1)),
                    remote_lamport=remote_lp,
                )
                send_msg(conn, resp)
            elif mtype == "WH_QUERY":
                product = str(msg.get("product"))
                if product in self.inventory:
                    send_msg(conn, {
                        "type": "WH_RESULT", "op": "query",
                        "product": product,
                        "qty": self.inventory[product],
                        "version": self.versions[product],
                    })
                else:
                    send_msg(conn, {"type": "WH_RESULT", "op": "query", "status": "bad_request"})
            elif mtype == "WH_QUERY_ALL":
                with self.lamport_lock:
                    lp = self.lamport
                with self.ledger_lock:
                    led = sorted_ledger(list(self.ledger))
                send_msg(conn, {
                    "type": "WH_RESULT", "op": "query_all",
                    "inventory": dict(self.inventory),
                    "versions": dict(self.versions),
                    "ledger": led,
                    "lamport": lp,
                })
            elif mtype == "WH_SUBSCRIBE":
                self._subscribe(int(msg.get("trader_id", -1)), str(msg.get("host")), int(msg.get("port", 0)))
                send_msg(conn, {"type": "WH_RESULT", "op": "subscribe", "status": "ok"})
            elif mtype == "WH_UNSUBSCRIBE":
                self._unsubscribe(int(msg.get("trader_id", -1)))
                send_msg(conn, {"type": "WH_RESULT", "op": "unsubscribe", "status": "ok"})
            elif mtype == "WH_STATS":
                # Snapshot stats under the lock, then release the lock before sending so
                # we never block buy/sell handlers that need the same lock to record stats.
                with self.stats_lock:
                    snap = {
                        "type": "WH_RESULT", "op": "stats",
                        "shipped_total": self.shipped_total,
                        "deposited_total": self.deposited_total,
                        "buy_attempts": self.buy_attempts,
                        "buy_oversold": self.buy_oversold,
                        "inventory": dict(self.inventory),
                    }
                    # Optional, opt-in: caller can ask for the per-event timeline by setting
                    # include_timeline=True. Otherwise we omit it (it can be huge under load).
                    if msg.get("include_timeline"):
                        snap["shipped_timeline"] = list(self.shipped_timeline)
                send_msg(conn, snap)
            elif mtype == "WH_RESET_STATS":
                self._reset_measurement_baseline()
                send_msg(conn, {"type": "WH_RESULT", "op": "reset_stats", "status": "ok"})
            elif mtype == "WH_SHUTDOWN":
                send_msg(conn, {"type": "WH_RESULT", "op": "shutdown", "status": "ok"})
                self._stop.set()
            else:
                send_msg(conn, {"type": "WH_RESULT", "status": "bad_request"})
        except Exception as e:
            self._log(f"handler error: {e}")
        finally:
            try:
                conn.close()
            except Exception:
                pass

    # ---- main loop ----

    def serve(self) -> None:
        # SIGTERM handling (see notes in peer.py / trader.py).
        import signal

        def _sig(_signum, _frame):
            self._stop.set()
            os._exit(0)

        try:
            signal.signal(signal.SIGTERM, _sig)
            signal.signal(signal.SIGINT, _sig)
        except (ValueError, OSError):
            pass

        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind((self.host, self.port))
        srv.listen(256)
        srv.settimeout(0.5)
        self._log(f"Listening on {self.host}:{self.port} (state={self.inv_path})")

        threading.Thread(target=self._invalidation_loop, daemon=True).start()

        while not self._stop.is_set():
            try:
                conn, _addr = srv.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            disable_time_wait(conn)
            threading.Thread(target=self._handle_conn, args=(conn,), daemon=True).start()

        try:
            srv.close()
        except Exception:
            pass
        self.invq.put(None)
        self._log("Shutting down")


def main() -> None:
    line = sys.stdin.readline()
    cfg = SystemConfig.from_json(line)
    Warehouse(cfg).serve()


if __name__ == "__main__":
    main()
