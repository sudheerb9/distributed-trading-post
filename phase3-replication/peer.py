# peer.py
#
# Buyer or seller process. Each peer:
#   * runs a tiny TCP server so traders can deliver SOLE_TRADER / NEW_TRADER updates,
#   * picks a random trader from its current alive-set for each request,
#   * if a trader fails to respond, retries against another alive trader (with the
#     same request_id, so the warehouse won't double-apply on retry).
#
# Sellers accrue Ng goods every Tg seconds, then deposit them with a randomly chosen
# trader. Buyers issue back-to-back BUY_REQUESTs (no sleep) so the experiments give
# us a reasonable read on system throughput.

from __future__ import annotations

import argparse
import os
import random
import socket
import sys
import threading
import time
import uuid

from config import PRODUCTS, SystemConfig, Endpoint, event_timestamp
from messaging import recv_msg, send_msg, request_response, disable_time_wait


REQUEST_TIMEOUT = 4.0


class Peer:
    def __init__(self, cfg: SystemConfig, my_peer_id: int):
        self.cfg = cfg
        self.my_id = my_peer_id
        me = next(p for p in cfg.peers if p.peer_id == my_peer_id)
        self.host = me.endpoint.host
        self.port = me.endpoint.port
        self.role = me.role
        self.product = me.product

        # The set of traders we currently believe are alive. Mutated by SOLE_TRADER /
        # NEW_TRADER messages. We always pick from this set when issuing a request.
        self._traders_lock = threading.Lock()
        self.alive_traders: dict[int, Endpoint] = {t.trader_id: t.endpoint for t in cfg.traders}

        self._stop = threading.Event()

        # Stats for measure.py to scrape.
        self._stats_lock = threading.Lock()
        self.stats_buy_attempts = 0
        self.stats_buy_ok = 0
        self.stats_buy_oversold = 0
        self.stats_buy_failed = 0       # never got an answer (timeout, all traders down)
        self.stats_buy_denied_cache = 0
        self.stats_sell_attempts = 0
        self.stats_sell_ok = 0
        self.stats_sell_failed = 0
        self.latencies_ms: list[float] = []

        self.log_path = os.path.join(cfg.log_dir or os.path.join(os.path.dirname(__file__), "logs"),
                                     f"peer_{self.my_id}_{self.role}.txt")
        os.makedirs(os.path.dirname(self.log_path), exist_ok=True)

    def _log(self, msg: str) -> None:
        line = f"{event_timestamp()} [peer {self.my_id} {self.role}] {msg}"
        print(line, flush=True)
        try:
            with open(self.log_path, "a") as f:
                f.write(line + "\n")
        except OSError:
            pass

    # ----- server (control plane only) -----

    def _handle_conn(self, conn: socket.socket) -> None:
        try:
            try:
                conn.settimeout(2.0)
            except OSError:
                pass
            msg = recv_msg(conn)
            if not isinstance(msg, dict):
                return
            mtype = msg.get("type")
            if mtype == "SOLE_TRADER":
                alive = list(msg.get("alive_traders", []))
                with self._traders_lock:
                    # Drop traders not in `alive`. (alive_traders is the survivor's view.)
                    alive_set = set(int(x) for x in alive)
                    drop = [tid for tid in self.alive_traders if tid not in alive_set]
                    for tid in drop:
                        del self.alive_traders[tid]
                self._log(f"SOLE_TRADER notice: keeping {sorted(alive_set)} (dropped {drop})")
            elif mtype == "NEW_TRADER":
                tid = int(msg.get("trader_id", -1))
                host = str(msg.get("host"))
                port = int(msg.get("port", 0))
                if tid >= 0 and port > 0:
                    with self._traders_lock:
                        self.alive_traders[tid] = Endpoint(host=host, port=port)
                    self._log(f"NEW_TRADER notice: adding {tid} at {host}:{port}")
            elif mtype == "GET_PEER_STATS":
                with self._stats_lock:
                    send_msg(conn, {
                        "type": "PEER_STATS",
                        "peer_id": self.my_id,
                        "role": self.role,
                        "buy_attempts": self.stats_buy_attempts,
                        "buy_ok": self.stats_buy_ok,
                        "buy_oversold": self.stats_buy_oversold,
                        "buy_failed": self.stats_buy_failed,
                        "buy_denied_cache": self.stats_buy_denied_cache,
                        "sell_attempts": self.stats_sell_attempts,
                        "sell_ok": self.stats_sell_ok,
                        "sell_failed": self.stats_sell_failed,
                        "latencies_ms": list(self.latencies_ms),
                    })
            elif mtype == "RESET_PEER_STATS":
                with self._stats_lock:
                    self.stats_buy_attempts = 0
                    self.stats_buy_ok = 0
                    self.stats_buy_oversold = 0
                    self.stats_buy_failed = 0
                    self.stats_buy_denied_cache = 0
                    self.stats_sell_attempts = 0
                    self.stats_sell_ok = 0
                    self.stats_sell_failed = 0
                    self.latencies_ms.clear()
                send_msg(conn, {"type": "PEER_RESULT", "status": "ok"})
            elif mtype == "SHUTDOWN":
                send_msg(conn, {"type": "PEER_RESULT", "status": "ok"})
                self._stop.set()
            else:
                send_msg(conn, {"type": "PEER_RESULT", "status": "bad_request"})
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
        srv.listen(64)
        srv.settimeout(0.5)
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

    # ----- request issuance -----

    def _pick_trader(self, exclude: set[int] | None = None) -> tuple[int, Endpoint] | None:
        with self._traders_lock:
            candidates = [(tid, ep) for tid, ep in self.alive_traders.items()
                          if not exclude or tid not in exclude]
        if not candidates:
            return None
        return random.choice(candidates)

    def _issue(self, msg: dict, *, expected_resp_type: str) -> dict | None:
        # Try traders in random order (excluding ones that already failed for this request_id).
        # Same request_id is reused across retries — warehouse idempotency cache makes that safe.
        tried: set[int] = set()
        for _attempt in range(max(1, len(self.alive_traders) + 1)):
            choice = self._pick_trader(exclude=tried)
            if choice is None:
                return None
            tid, ep = choice
            tried.add(tid)
            t0 = time.perf_counter()
            resp = request_response(ep.host, ep.port, msg, timeout=REQUEST_TIMEOUT)
            elapsed_ms = (time.perf_counter() - t0) * 1000
            if isinstance(resp, dict) and resp.get("type") == expected_resp_type:
                with self._stats_lock:
                    self.latencies_ms.append(elapsed_ms)
                return resp
            # Trader didn't respond properly — likely just died. Drop it from our local set
            # so the next attempt skips it.
            with self._traders_lock:
                if tid in self.alive_traders:
                    self._log(f"Trader {tid} unresponsive, dropping from local alive set")
                    del self.alive_traders[tid]
        return None

    def _buyer_loop(self) -> None:
        n_target = self.cfg.n_buy_requests
        count = 0
        if self.cfg.buyer_warmup_s and self.cfg.buyer_warmup_s > 0:
            time.sleep(self.cfg.buyer_warmup_s)
        think_s = max(0.0, float(self.cfg.buyer_think_ms) / 1000.0)
        while not self._stop.is_set() and (n_target <= 0 or count < n_target):
            count += 1
            with self._stats_lock:
                self.stats_buy_attempts += 1
            product = random.choice(PRODUCTS)
            qty = random.randint(1, 3)
            req_id = f"buy-{self.my_id}-{count}-{uuid.uuid4().hex[:8]}"
            msg = {"type": "BUY_REQUEST", "request_id": req_id,
                   "buyer_id": self.my_id, "product": product, "qty": qty}
            resp = self._issue(msg, expected_resp_type="BUY_RESULT")
            if resp is None:
                with self._stats_lock:
                    self.stats_buy_failed += 1
                self._log(f"BUY {req_id} {product}x{qty} → no trader responded")
                continue
            status = str(resp.get("status"))
            if status == "ok":
                with self._stats_lock:
                    self.stats_buy_ok += 1
            elif status == "oversold":
                with self._stats_lock:
                    self.stats_buy_oversold += 1
            elif status == "denied_cache":
                with self._stats_lock:
                    self.stats_buy_denied_cache += 1
            else:
                with self._stats_lock:
                    self.stats_buy_failed += 1
            self._log(f"BUY {req_id} {product}x{qty} via trader {resp.get('trader_id')} → {status}")
            if think_s > 0:
                time.sleep(think_s)
        self._log(f"Buyer loop done after {count} attempts")

    def _seller_loop(self) -> None:
        # Accrue Ng goods every Tg seconds, then deposit them.
        ticks_done = 0
        n_ticks = self.cfg.n_sell_ticks
        while not self._stop.is_set() and (n_ticks <= 0 or ticks_done < n_ticks):
            time.sleep(self.cfg.tg)
            ticks_done += 1
            qty = self.cfg.ng
            with self._stats_lock:
                self.stats_sell_attempts += 1
            req_id = f"sell-{self.my_id}-{ticks_done}-{uuid.uuid4().hex[:8]}"
            msg = {"type": "SELL_REQUEST", "request_id": req_id,
                   "seller_id": self.my_id, "product": self.product, "qty": qty}
            resp = self._issue(msg, expected_resp_type="SELL_RESULT")
            if resp is None:
                with self._stats_lock:
                    self.stats_sell_failed += 1
                self._log(f"SELL {req_id} {self.product}x{qty} → no trader responded")
                continue
            status = str(resp.get("status"))
            if status == "ok":
                with self._stats_lock:
                    self.stats_sell_ok += 1
            else:
                with self._stats_lock:
                    self.stats_sell_failed += 1
            self._log(f"SELL {req_id} {self.product}x{qty} via trader {resp.get('trader_id')} → {status}")
        self._log(f"Seller loop done after {ticks_done} ticks")

    # ----- entry -----

    def run(self) -> None:
        # Install an explicit SIGTERM/SIGINT handler that sets _stop. Without this,
        # Python's default SIGTERM handler raises SystemExit in the *main* thread only
        # — the buyer/seller worker threads keep running and the process never dies
        # (which previously caused old peers to keep hammering after a test ended).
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
        time.sleep(0.3)
        if self.role == "buyer":
            threading.Thread(target=self._buyer_loop, daemon=True).start()
        elif self.role == "seller":
            threading.Thread(target=self._seller_loop, daemon=True).start()
        # Stay alive: we still need our server up so traders/launcher can scrape stats
        # or push SOLE_TRADER / NEW_TRADER notices long after the workload finishes.
        while not self._stop.is_set():
            time.sleep(1.0)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--peer-id", type=int, required=True)
    args = parser.parse_args()
    cfg = SystemConfig.from_json(sys.stdin.readline())
    Peer(cfg, args.peer_id).run()


if __name__ == "__main__":
    main()
