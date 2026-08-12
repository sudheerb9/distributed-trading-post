# trader.py
#
# Trader process. There are Nt of these. Each one:
#   * accepts BUY_REQUEST / SELL_REQUEST messages from peers,
#   * forwards them to the central warehouse (cache-less mode), or consults a local
#     cache before forwarding (cache mode, push-invalidated by the warehouse),
#   * exchanges heartbeats with its peer trader(s) for fault detection (FT mode),
#   * if a heartbeat times out, broadcasts SOLE_TRADER to all peers so future
#     traffic skips the dead trader,
#   * (optional A5) if its sustained request rate exceeds AUTOSCALE_QPS, it asks the
#     launcher to spawn an additional trader.
#
# Process model: one process. Inside this process we use threads liberally — one for
# the TCP server, one per inbound connection, one for heartbeats, one for autoscale,
# and (in cache mode) the WH push-invalidation handler runs on the inbound thread
# pool just like every other message.

from __future__ import annotations

import argparse
import json
import os
import socket
import sys
import threading
import time
from collections import deque

from config import PRODUCTS, SystemConfig, Endpoint, event_timestamp
from messaging import recv_msg, send_msg, request_response, fire_and_forget, disable_time_wait
from ledger_ops import replay_inventory


HEARTBEAT_TIMEOUT = 0.4   # how long we wait per heartbeat reply
AUTOSCALE_WINDOW_S = 10.0 # rolling window for QPS calculation
AUTOSCALE_COOLDOWN_S = 30.0


class Trader:
    def __init__(self, cfg: SystemConfig, my_trader_id: int):
        self.cfg = cfg
        self.my_id = my_trader_id

        # My own endpoint
        me = next(t for t in cfg.traders if t.trader_id == my_trader_id)
        self.host = me.endpoint.host
        self.port = me.endpoint.port
        # Other live traders. We mutate this set on failover so it stays accurate.
        self._peers_lock = threading.Lock()
        self.peer_traders: dict[int, Endpoint] = {
            t.trader_id: t.endpoint for t in cfg.traders if t.trader_id != my_trader_id
        }
        self.alive_traders: set[int] = {t.trader_id for t in cfg.traders}

        self.mode = cfg.mode  # "cacheless" or "cache"
        self.warehouse = cfg.warehouse
        self.launcher_ctrl = cfg.launcher_ctrl

        # Cache state (only meaningful in mode="cache")
        self._cache_lock = threading.Lock()
        self.cache_qty: dict[str, int] = {p: 0 for p in PRODUCTS}
        self.cache_ver: dict[str, int] = {p: 0 for p in PRODUCTS}
        # Reservations: how much we've already promised to buyers but haven't heard back from
        # the warehouse yet. Without this, several concurrent buys can each look at cache_qty,
        # see plenty available, and all forward to the WH — boosting over-selling artificially.
        # Reservations bring concurrent over-selling down to the level you'd expect from a
        # legitimately stale cache.
        self.cache_reserved: dict[str, int] = {p: 0 for p in PRODUCTS}

        # Lamport logical clock + merged warehouse ledger (cache mode). cache_qty / cache_ver
        # are recomputed by replaying merged_ledger in (lc, issuer, request_id) order.
        self.lamport_lock = threading.Lock()
        self.lamport = 0
        self.merged_ledger: dict[str, dict] = {}

        # Stats
        self._stats_lock = threading.Lock()
        self.stats_buy_attempts = 0
        self.stats_buy_ok = 0
        self.stats_buy_oversold_at_wh = 0  # forwarded buy that WH rejected
        self.stats_buy_undersold_at_cache = 0  # cache said "no", we rejected without forwarding
        self.stats_sell_ok = 0
        self.req_window: deque[float] = deque()  # timestamps of inbound peer requests, for autoscale

        # FT
        self._stop = threading.Event()
        self.heartbeat_s = cfg.heartbeat_s
        self.heartbeat_misses_threshold = cfg.heartbeat_misses
        self._missed: dict[int, int] = {tid: 0 for tid in self.peer_traders}

        # Autoscale
        self.autoscale = cfg.autoscale
        self.autoscale_qps = cfg.autoscale_qps
        self._last_autoscale_request = 0.0

        # Logging
        self.log_path = os.path.join(cfg.log_dir or os.path.join(os.path.dirname(__file__), "logs"),
                                     f"trader_{self.my_id}.txt")
        os.makedirs(os.path.dirname(self.log_path), exist_ok=True)

    # ----- logging -----

    def _log(self, msg: str) -> None:
        line = f"{event_timestamp()} [trader {self.my_id}] {msg}"
        print(line, flush=True)
        try:
            with open(self.log_path, "a") as f:
                f.write(line + "\n")
        except OSError:
            pass

    # ----- subscribe / initial sync -----

    def _replay_cache_from_ledger(self) -> None:
        inv, ver = replay_inventory(list(self.merged_ledger.values()), PRODUCTS)
        for p in PRODUCTS:
            self.cache_qty[p] = inv[p]
            self.cache_ver[p] = ver[p]

    def _merge_ledger_entries(self, entries: list[dict]) -> None:
        if self.mode != "cache":
            return
        with self._cache_lock:
            for e in entries:
                self.merged_ledger[str(e["request_id"])] = e
            self._replay_cache_from_ledger()

    def _subscribe_to_warehouse(self) -> None:
        if self.mode != "cache":
            return
        msg = {"type": "WH_SUBSCRIBE", "trader_id": self.my_id, "host": self.host, "port": self.port}
        for _attempt in range(5):
            resp = request_response(self.warehouse.host, self.warehouse.port, msg, timeout=2.0)
            if resp and resp.get("status") == "ok":
                self._log("Subscribed to warehouse cache invalidations")
                return
            time.sleep(0.2)
        self._log("WARN: failed to subscribe to warehouse")

    def _bootstrap_cache(self) -> None:
        if self.mode != "cache":
            return
        resp = request_response(self.warehouse.host, self.warehouse.port,
                                {"type": "WH_QUERY_ALL"}, timeout=2.0)
        if not resp or "inventory" not in resp:
            return
        led = resp.get("ledger")
        if isinstance(led, list) and led:
            with self._cache_lock:
                self.merged_ledger = {str(e["request_id"]): e for e in led}
                self._replay_cache_from_ledger()
        else:
            with self._cache_lock:
                for p, q in resp["inventory"].items():
                    if p in PRODUCTS:
                        self.cache_qty[p] = int(q)
                        self.cache_ver[p] = int(resp.get("versions", {}).get(p, 0))
        lm = resp.get("lamport")
        if lm is not None:
            with self.lamport_lock:
                self.lamport = max(self.lamport, int(lm))

    # ----- inbound handlers -----

    def _record_inbound(self) -> None:
        # Bookkeeping for autoscale. Trim the window so it stays small.
        now = time.time()
        with self._stats_lock:
            self.req_window.append(now)
            cutoff = now - AUTOSCALE_WINDOW_S
            while self.req_window and self.req_window[0] < cutoff:
                self.req_window.popleft()

    def _handle_buy_request(self, msg: dict) -> dict:
        request_id = str(msg.get("request_id"))
        product = str(msg.get("product"))
        qty = int(msg.get("qty", 0))
        buyer_id = int(msg.get("buyer_id", -1))

        if product not in PRODUCTS or qty <= 0:
            return {"type": "BUY_RESULT", "request_id": request_id, "status": "bad_request",
                    "filled_qty": 0, "trader_id": self.my_id}

        with self._stats_lock:
            self.stats_buy_attempts += 1

        if self.mode == "cache":
            # Take a reservation if cache says we have enough; otherwise reject locally.
            with self._cache_lock:
                effective = self.cache_qty[product] - self.cache_reserved[product]
                if effective < qty:
                    with self._stats_lock:
                        self.stats_buy_undersold_at_cache += 1
                    self._log(
                        f"Trader {self.my_id} informed buyer {buyer_id} that no {product.title()} was available "
                        f"(requested {qty} units; cache effective availability {effective})."
                    )
                    return {"type": "BUY_RESULT", "request_id": request_id, "status": "denied_cache",
                            "filled_qty": 0, "trader_id": self.my_id, "reason": "cache_empty"}
                self.cache_reserved[product] += qty
            try:
                wh_resp = self._forward_buy(request_id, product, qty)
            finally:
                with self._cache_lock:
                    self.cache_reserved[product] = max(0, self.cache_reserved[product] - qty)
        else:
            wh_resp = self._forward_buy(request_id, product, qty)

        if not isinstance(wh_resp, dict):
            return {"type": "BUY_RESULT", "request_id": request_id, "status": "wh_unreachable",
                    "filled_qty": 0, "trader_id": self.my_id}
        if wh_resp.get("status") == "ok":
            with self._stats_lock:
                self.stats_buy_ok += 1
            self._log(
                f"Trader {self.my_id} informed buyer {buyer_id} that {qty} unit(s) of {product.title()} "
                f"have been transferred (request_id={request_id})."
            )
            return {"type": "BUY_RESULT", "request_id": request_id, "status": "ok",
                    "filled_qty": qty, "trader_id": self.my_id}
        if wh_resp.get("status") == "oversold":
            with self._stats_lock:
                self.stats_buy_oversold_at_wh += 1
            self._log(
                f"Trader {self.my_id} informed buyer {buyer_id} that {product.title()} could not be shipped: "
                f"warehouse rejected the buy because inventory was oversold (request_id={request_id})."
            )
            return {"type": "BUY_RESULT", "request_id": request_id, "status": "oversold",
                    "filled_qty": 0, "trader_id": self.my_id}
        return {"type": "BUY_RESULT", "request_id": request_id, "status": "denied",
                "filled_qty": 0, "trader_id": self.my_id, "wh_status": wh_resp.get("status")}

    def _forward_buy(self, request_id: str, product: str, qty: int) -> dict | None:
        with self.lamport_lock:
            self.lamport += 1
            t = self.lamport
        wh_resp = request_response(
            self.warehouse.host, self.warehouse.port,
            {"type": "WH_BUY", "request_id": request_id, "product": product, "qty": qty,
             "trader_id": self.my_id, "lamport": t},
            timeout=3.0,
        )
        if isinstance(wh_resp, dict):
            if wh_resp.get("ledger_lc") is not None:
                with self.lamport_lock:
                    self.lamport = max(self.lamport, int(wh_resp["ledger_lc"]))
            le = wh_resp.get("ledger_entry")
            if isinstance(le, dict) and self.mode == "cache":
                self._merge_ledger_entries([le])
        return wh_resp

    def _handle_sell_request(self, msg: dict) -> dict:
        request_id = str(msg.get("request_id"))
        product = str(msg.get("product"))
        qty = int(msg.get("qty", 0))
        seller_id = int(msg.get("seller_id", -1))

        if product not in PRODUCTS or qty <= 0:
            return {"type": "SELL_RESULT", "request_id": request_id, "status": "bad_request",
                    "trader_id": self.my_id}

        with self.lamport_lock:
            self.lamport += 1
            t = self.lamport
        wh_resp = request_response(
            self.warehouse.host, self.warehouse.port,
            {"type": "WH_SELL", "request_id": request_id, "product": product, "qty": qty,
             "seller_id": seller_id, "trader_id": self.my_id, "lamport": t},
            timeout=3.0,
        )
        if isinstance(wh_resp, dict):
            if wh_resp.get("ledger_lc") is not None:
                with self.lamport_lock:
                    self.lamport = max(self.lamport, int(wh_resp["ledger_lc"]))
            le = wh_resp.get("ledger_entry")
            if isinstance(le, dict) and self.mode == "cache":
                self._merge_ledger_entries([le])
        if not isinstance(wh_resp, dict):
            return {"type": "SELL_RESULT", "request_id": request_id, "status": "wh_unreachable",
                    "trader_id": self.my_id}
        if wh_resp.get("status") == "ok":
            with self._stats_lock:
                self.stats_sell_ok += 1
            self._log(
                f"Trader {self.my_id} forwarded {qty} unit(s) of {product.title()} from seller {seller_id} "
                f"to the warehouse; goods were stocked (request_id={request_id})."
            )
            return {"type": "SELL_RESULT", "request_id": request_id, "status": "ok",
                    "trader_id": self.my_id, "available": wh_resp.get("available")}
        return {"type": "SELL_RESULT", "request_id": request_id, "status": str(wh_resp.get("status")),
                "trader_id": self.my_id}

    def _handle_invalidate(self, msg: dict) -> None:
        if self.mode != "cache":
            return
        if msg.get("snapshot"):
            led = msg.get("ledger")
            if isinstance(led, list) and led:
                with self._cache_lock:
                    self.merged_ledger = {str(e["request_id"]): e for e in led}
                    self._replay_cache_from_ledger()
            else:
                inv = msg.get("inventory", {})
                vers = msg.get("versions", {})
                with self._cache_lock:
                    for p in PRODUCTS:
                        if p in inv:
                            self.cache_qty[p] = int(inv[p])
                            self.cache_ver[p] = int(vers.get(p, 0))
            lm = msg.get("lamport")
            if lm is not None:
                with self.lamport_lock:
                    self.lamport = max(self.lamport, int(lm))
            return
        led_e = msg.get("ledger_entry")
        if isinstance(led_e, dict):
            self._merge_ledger_entries([led_e])
            return
        product = str(msg.get("product"))
        if product not in PRODUCTS:
            return
        version = int(msg.get("version", 0))
        qty = int(msg.get("qty", 0))
        with self._cache_lock:
            if version > self.cache_ver[product]:
                self.cache_qty[product] = qty
                self.cache_ver[product] = version

    def _handle_heartbeat(self, msg: dict) -> dict:
        return {"type": "IM_HERE", "trader_id": self.my_id}

    def _handle_sole_trader(self, msg: dict) -> None:
        # Another trader has informed us they're now sole. This typically means we ourselves
        # were declared dead (clock skew, missed packets). We just log and continue — the
        # other trader will probably notice us via a heartbeat reply and re-include us, but
        # right now buyers are routing only to them.
        survivor = int(msg.get("trader_id", -1))
        self._log(f"Notified that trader {survivor} is now sole. (No-op locally.)")

    def _handle_new_trader(self, msg: dict) -> None:
        # Launcher tells us about a new sibling trader (autoscale).
        tid = int(msg.get("trader_id", -1))
        host = str(msg.get("host"))
        port = int(msg.get("port", 0))
        if tid < 0 or tid == self.my_id:
            return
        with self._peers_lock:
            self.peer_traders[tid] = Endpoint(host=host, port=port)
            self.alive_traders.add(tid)
            self._missed[tid] = 0
        self._log(f"Learned about new sibling trader {tid} at {host}:{port}")

    def _handle_stats(self) -> dict:
        with self._stats_lock:
            ba, bo, bu, bv, so, rq = (
                self.stats_buy_attempts,
                self.stats_buy_ok,
                self.stats_buy_oversold_at_wh,
                self.stats_buy_undersold_at_cache,
                self.stats_sell_ok,
                len(self.req_window),
            )
        with self.lamport_lock:
            lp = self.lamport
        with self._cache_lock:
            cq = dict(self.cache_qty)
            cv = dict(self.cache_ver)
            n_merged = len(self.merged_ledger)
        with self._peers_lock:
            alive = sorted(self.alive_traders)
        return {
            "type": "TRADER_STATS",
            "trader_id": self.my_id,
            "buy_attempts": ba,
            "buy_ok": bo,
            "buy_oversold_at_wh": bu,
            "buy_undersold_at_cache": bv,
            "sell_ok": so,
            "cache_qty": cq,
            "cache_ver": cv,
            "merged_ledger_entries": n_merged,
            "lamport": lp,
            "alive_traders": alive,
            "qps_window_count": rq,
        }

    # ----- main TCP server -----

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

            # Count peer-originated requests for autoscale.
            if mtype in ("BUY_REQUEST", "SELL_REQUEST"):
                self._record_inbound()

            if mtype == "BUY_REQUEST":
                send_msg(conn, self._handle_buy_request(msg))
            elif mtype == "SELL_REQUEST":
                send_msg(conn, self._handle_sell_request(msg))
            elif mtype == "WH_INVALIDATE":
                self._handle_invalidate(msg)
            elif mtype == "ARE_YOU_THERE":
                send_msg(conn, self._handle_heartbeat(msg))
            elif mtype == "SOLE_TRADER":
                self._handle_sole_trader(msg)
            elif mtype == "NEW_TRADER":
                self._handle_new_trader(msg)
            elif mtype == "GET_STATS":
                send_msg(conn, self._handle_stats())
            elif mtype == "RESET_STATS":
                with self._stats_lock:
                    self.stats_buy_attempts = 0
                    self.stats_buy_ok = 0
                    self.stats_buy_oversold_at_wh = 0
                    self.stats_buy_undersold_at_cache = 0
                    self.stats_sell_ok = 0
                    self.req_window.clear()
                send_msg(conn, {"type": "TRADER_RESULT", "status": "ok"})
            elif mtype == "SHUTDOWN":
                send_msg(conn, {"type": "TRADER_RESULT", "status": "ok"})
                self._stop.set()
            else:
                send_msg(conn, {"type": "TRADER_RESULT", "status": "bad_request",
                                "detail": f"unknown type: {mtype}"})
        except Exception as e:
            self._log(f"handler error: {e}")
        finally:
            try:
                conn.close()
            except Exception:
                pass

    def _serve(self) -> None:
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind((self.host, self.port))
        srv.listen(256)
        srv.settimeout(0.5)
        self._log(f"Listening on {self.host}:{self.port} mode={self.mode}")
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
        self._log("Server stopped")

    # ----- heartbeat + failover -----

    def _heartbeat_loop(self) -> None:
        while not self._stop.is_set():
            time.sleep(self.heartbeat_s)
            with self._peers_lock:
                targets = list(self.peer_traders.items())
                alive_now = set(self.alive_traders)
            for tid, ep in targets:
                if tid not in alive_now:
                    continue
                resp = request_response(ep.host, ep.port, {"type": "ARE_YOU_THERE", "trader_id": self.my_id},
                                        timeout=HEARTBEAT_TIMEOUT)
                if isinstance(resp, dict) and resp.get("type") == "IM_HERE":
                    self._missed[tid] = 0
                else:
                    self._missed[tid] = self._missed.get(tid, 0) + 1
                    if self._missed[tid] >= self.heartbeat_misses_threshold:
                        self._declare_dead(tid)

    def _declare_dead(self, tid: int) -> None:
        with self._peers_lock:
            if tid not in self.alive_traders:
                return
            self.alive_traders.discard(tid)
            still_alive = sorted(self.alive_traders)
        self._log(f"Trader {tid} appears dead (missed {self._missed[tid]} heartbeats); "
                  f"declaring myself sole/alive in {still_alive}")
        # Tell every peer + every remaining trader.
        msg = {"type": "SOLE_TRADER",
               "trader_id": self.my_id,
               "alive_traders": still_alive,
               "sender_endpoint": {"host": self.host, "port": self.port}}
        for p in self.cfg.peers:
            fire_and_forget(p.endpoint.host, p.endpoint.port, msg, timeout=0.5)
        with self._peers_lock:
            for other_tid, ep in self.peer_traders.items():
                if other_tid == tid:
                    continue
                fire_and_forget(ep.host, ep.port, msg, timeout=0.5)

    # ----- autoscale loop -----

    def _autoscale_loop(self) -> None:
        if not self.autoscale:
            return
        while not self._stop.is_set():
            time.sleep(2.0)
            with self._stats_lock:
                qps = len(self.req_window) / AUTOSCALE_WINDOW_S
            with self._peers_lock:
                n_alive = len(self.alive_traders)
            if qps >= self.autoscale_qps and (time.time() - self._last_autoscale_request) > AUTOSCALE_COOLDOWN_S:
                self._last_autoscale_request = time.time()
                self._log(f"Autoscale trigger: qps={qps:.1f} threshold={self.autoscale_qps} "
                          f"alive_traders={n_alive}; asking launcher to spawn a new trader")
                resp = request_response(
                    self.launcher_ctrl.host, self.launcher_ctrl.port,
                    {"type": "SPAWN_TRADER", "requested_by": self.my_id, "qps": qps},
                    timeout=5.0,
                )
                if isinstance(resp, dict) and resp.get("status") == "ok":
                    new_tid = int(resp.get("trader_id", -1))
                    new_host = str(resp.get("host"))
                    new_port = int(resp.get("port", 0))
                    if new_tid >= 0 and new_port > 0:
                        with self._peers_lock:
                            self.peer_traders[new_tid] = Endpoint(host=new_host, port=new_port)
                            self.alive_traders.add(new_tid)
                            self._missed[new_tid] = 0
                        self._log(f"Launcher spawned trader {new_tid} at {new_host}:{new_port}")
                else:
                    self._log(f"Autoscale request failed: {resp}")

    # ----- entry -----

    def run(self) -> None:
        # Same signal-handler dance as peer.py: ensure SIGTERM actually kills the process
        # rather than just exiting the main thread (which would leave handler/heartbeat
        # daemon threads alive but useless).
        import signal

        def _sig(_signum, _frame):
            self._stop.set()
            os._exit(0)

        try:
            signal.signal(signal.SIGTERM, _sig)
            signal.signal(signal.SIGINT, _sig)
        except (ValueError, OSError):
            pass

        threading.Thread(target=self._serve, daemon=True).start()
        # Brief settle so our server is up before we contact warehouse / start heartbeats.
        time.sleep(0.3)
        self._subscribe_to_warehouse()
        self._bootstrap_cache()
        threading.Thread(target=self._heartbeat_loop, daemon=True).start()
        threading.Thread(target=self._autoscale_loop, daemon=True).start()
        # Idle until shutdown
        while not self._stop.is_set():
            time.sleep(0.5)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--trader-id", type=int, required=True)
    args = parser.parse_args()
    cfg = SystemConfig.from_json(sys.stdin.readline())
    Trader(cfg, args.trader_id).run()


if __name__ == "__main__":
    main()
