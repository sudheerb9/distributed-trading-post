# launcher.py
#
# Spawns the warehouse + Nt traders + Np peers, each as its own *process* (multiprocessing
# semantics, not threads — they have no shared memory and talk only over TCP).
#
# The launcher also runs a small control socket so traders can ask it to spawn a new
# trader at runtime (autoscale, A5). The control socket additionally exposes:
#   * KILL_TRADER   — used by the FT experiment to murder a trader on demand,
#   * SHUTDOWN      — clean teardown of every child process,
#   * GET_TRADERS   — current trader registry.
#
# Process model:
#   * subprocess.Popen with stdin=PIPE so we can ship the SystemConfig JSON to each
#     child on its first line of stdin. Subprocess + stdin is the easiest way to
#     guarantee process isolation and inherits stdout to the launcher's terminal so
#     program_output.txt captures everything.

from __future__ import annotations

import argparse
import json
import os
import random
import signal
import socket
import subprocess
import sys
import threading
import time
from dataclasses import asdict
from typing import Optional

from config import (
    PRODUCTS,
    DEFAULT_HOST,
    DEFAULT_BASE_PORT,
    DEFAULT_NG,
    DEFAULT_TG,
    DEFAULT_HEARTBEAT_S,
    DEFAULT_HEARTBEAT_MISSES,
    DEFAULT_AUTOSCALE_QPS,
    Endpoint,
    PeerConfig,
    SystemConfig,
    TraderConfig,
)
from messaging import recv_msg, send_msg, fire_and_forget, request_response


HERE = os.path.dirname(os.path.abspath(__file__))
WAREHOUSE_SCRIPT = os.path.join(HERE, "warehouse.py")
TRADER_SCRIPT = os.path.join(HERE, "trader.py")
PEER_SCRIPT = os.path.join(HERE, "peer.py")


def _port_free(host: str, port: int) -> bool:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    try:
        s.bind((host, port))
        return True
    except OSError:
        return False
    finally:
        try:
            s.close()
        except Exception:
            pass


def _alloc_ports(host: str, base: int, n: int) -> list[int]:
    # Pick n contiguous (or close-to-contiguous) free ports starting from `base`.
    chosen: list[int] = []
    candidate = base
    while len(chosen) < n:
        if _port_free(host, candidate):
            chosen.append(candidate)
        candidate += 1
        if candidate - base > 5000:
            raise RuntimeError("Could not find enough free ports")
    return chosen


class Launcher:
    def __init__(
        self,
        nt: int,
        nb: int,
        ns: int,
        mode: str,
        *,
        host: str = DEFAULT_HOST,
        base_port: int = DEFAULT_BASE_PORT,
        ng: int = DEFAULT_NG,
        tg: float = DEFAULT_TG,
        heartbeat_s: float = DEFAULT_HEARTBEAT_S,
        heartbeat_misses: int = DEFAULT_HEARTBEAT_MISSES,
        autoscale: bool = False,
        autoscale_qps: int = DEFAULT_AUTOSCALE_QPS,
        n_buy_requests: int = 100,
        n_sell_ticks: int = 0,
        buyer_warmup_s: float = 0.0,
        buyer_think_ms: float = 0.0,
        fault_kill_after_s: float = 0.0,
        fault_kill_target: int = 0,
        state_dir: str = "",
        log_dir: str = "",
    ):
        self.nt = nt
        self.nb = nb
        self.ns = ns
        self.mode = mode
        self.host = host
        self.base_port = base_port
        self.ng = ng
        self.tg = tg
        self.heartbeat_s = heartbeat_s
        self.heartbeat_misses = heartbeat_misses
        self.autoscale = autoscale
        self.autoscale_qps = autoscale_qps
        self.n_buy_requests = n_buy_requests
        self.n_sell_ticks = n_sell_ticks
        self.buyer_warmup_s = buyer_warmup_s
        self.buyer_think_ms = buyer_think_ms
        self.fault_kill_after_s = fault_kill_after_s
        self.fault_kill_target = fault_kill_target
        self.state_dir = state_dir or os.path.join(HERE, "state")
        self.log_dir = log_dir or os.path.join(HERE, "logs")
        os.makedirs(self.state_dir, exist_ok=True)
        os.makedirs(self.log_dir, exist_ok=True)

        self._proc_lock = threading.Lock()
        self.warehouse_proc: Optional[subprocess.Popen] = None
        self.trader_procs: dict[int, subprocess.Popen] = {}
        self.peer_procs: dict[int, subprocess.Popen] = {}
        self.config: Optional[SystemConfig] = None
        self.ctrl_endpoint: Optional[Endpoint] = None
        self._stop = threading.Event()
        self._next_trader_id_counter: int = 0  # bumped by autoscale

    # ---- config builders ----

    def _build_initial_config(self) -> SystemConfig:
        # Layout:
        #   base_port + 0                  : warehouse
        #   base_port + 1                  : launcher control
        #   base_port + 2 .. +1+nt         : traders
        #   base_port + 2+nt .. +1+nt+np   : peers
        # Slack ports for autoscale start above that.
        np_total = self.nb + self.ns
        ports = _alloc_ports(self.host, self.base_port, 2 + self.nt + np_total + 8)
        wh_ep = Endpoint(host=self.host, port=ports[0])
        ctrl_ep = Endpoint(host=self.host, port=ports[1])
        self.ctrl_endpoint = ctrl_ep

        traders: list[TraderConfig] = []
        for i in range(self.nt):
            traders.append(TraderConfig(
                trader_id=i,
                endpoint=Endpoint(host=self.host, port=ports[2 + i]),
                peer_traders=[],  # filled below
            ))
        # Fill peer_traders cross-references.
        for t in traders:
            t.peer_traders = [u.endpoint for u in traders if u.trader_id != t.trader_id]

        peers: list[PeerConfig] = []
        # Assign ports to peers
        peer_port_offset = 2 + self.nt
        idx = 0
        for b in range(self.nb):
            peers.append(PeerConfig(
                peer_id=idx,
                endpoint=Endpoint(host=self.host, port=ports[peer_port_offset + idx]),
                role="buyer",
                product=random.choice(PRODUCTS),
            ))
            idx += 1
        for s in range(self.ns):
            peers.append(PeerConfig(
                peer_id=idx,
                endpoint=Endpoint(host=self.host, port=ports[peer_port_offset + idx]),
                role="seller",
                product=random.choice(PRODUCTS),  # each seller picks one item type for the run
            ))
            idx += 1

        # Save the leftover ports for autoscale
        self._spare_ports = ports[2 + self.nt + np_total:]
        self._next_trader_id_counter = self.nt

        return SystemConfig(
            host=self.host,
            warehouse=wh_ep,
            launcher_ctrl=ctrl_ep,
            traders=traders,
            peers=peers,
            mode=self.mode,
            ng=self.ng,
            tg=self.tg,
            heartbeat_s=self.heartbeat_s,
            heartbeat_misses=self.heartbeat_misses,
            autoscale_qps=self.autoscale_qps,
            autoscale=self.autoscale,
            fault_kill_after_s=self.fault_kill_after_s,
            fault_kill_target=self.fault_kill_target,
            n_buy_requests=self.n_buy_requests,
            n_sell_ticks=self.n_sell_ticks,
            buyer_warmup_s=self.buyer_warmup_s,
            buyer_think_ms=self.buyer_think_ms,
            state_dir=self.state_dir,
            log_dir=self.log_dir,
        )

    # ---- subprocess spawning ----

    def _spawn(self, script: str, extra_args: list[str], cfg_json: str) -> subprocess.Popen:
        cmd = [sys.executable, script] + extra_args
        proc = subprocess.Popen(
            cmd,
            stdin=subprocess.PIPE,
            text=True,
        )
        assert proc.stdin is not None
        proc.stdin.write(cfg_json + "\n")
        proc.stdin.flush()
        proc.stdin.close()
        return proc

    # ---- lifecycle ----

    def start(self) -> SystemConfig:
        cfg = self._build_initial_config()
        self.config = cfg
        # Reset warehouse persistent state for a clean run (if a previous run left state).
        wh_state = os.path.join(self.state_dir, "warehouse_inventory.json")
        try:
            if os.path.isfile(wh_state):
                os.remove(wh_state)
        except OSError:
            pass

        cfg_json = cfg.to_json()

        # Assignment: peer list with addresses/ports lives in a configuration file.
        # We generate ports deterministically from --base-port and write the snapshot here
        # before spawning children (each child still receives the same JSON on stdin).
        config_path = os.path.join(self.log_dir, "system_config.json")
        try:
            with open(config_path, "w", encoding="utf-8") as f:
                json.dump(json.loads(cfg_json), f, indent=2)
                f.write("\n")
            print(f"[launcher] Wrote topology to {config_path}", flush=True)
        except OSError as e:
            print(f"[launcher] WARN: could not write {config_path}: {e}", flush=True)

        # 1) Warehouse (database server) — must start first.
        # 2–3) Traders, then Np = Nb + Ns peers (buyers + sellers). Assignment text
        # only mentions peers after the warehouse; Nt trader processes are required
        # by the rest of the handout (multiple trading posts).
        self.warehouse_proc = self._spawn(WAREHOUSE_SCRIPT, [], cfg_json)
        # Wait for it to be listening. We give it more than a few seconds because under
        # churn (when a previous experiment just tore down dozens of processes) the OS
        # can be briefly slow to fork new subprocesses.
        if not self._wait_port(cfg.warehouse.host, cfg.warehouse.port, timeout=15.0):
            # Best-effort kill so we don't leak the warehouse process.
            try:
                if self.warehouse_proc.poll() is None:
                    self.warehouse_proc.kill()
            except Exception:
                pass
            raise RuntimeError("Warehouse failed to come up")

        # Launcher control socket (in this process): autoscale / kill hooks for experiments.
        threading.Thread(target=self._serve_ctrl, daemon=True).start()
        time.sleep(0.1)

        # Traders (elected / appointed coordinators — one process per trading post)
        for t in cfg.traders:
            p = self._spawn(TRADER_SCRIPT, ["--trader-id", str(t.trader_id)], cfg_json)
            self.trader_procs[t.trader_id] = p
        for t in cfg.traders:
            self._wait_port(t.endpoint.host, t.endpoint.port, timeout=10.0)

        # Peers: Nb buyers + Ns sellers, each with its own host:port in system_config.json
        for pcfg in cfg.peers:
            p = self._spawn(PEER_SCRIPT, ["--peer-id", str(pcfg.peer_id)], cfg_json)
            self.peer_procs[pcfg.peer_id] = p
        for pcfg in cfg.peers:
            self._wait_port(pcfg.endpoint.host, pcfg.endpoint.port, timeout=10.0)

        print(f"[launcher] All processes up. mode={self.mode} traders={self.nt} buyers={self.nb} sellers={self.ns}",
              flush=True)

        # Schedule the artificial trader kill, if requested.
        if self.fault_kill_after_s and self.fault_kill_after_s > 0:
            t = threading.Timer(self.fault_kill_after_s, self.kill_trader, args=(self.fault_kill_target,))
            t.daemon = True
            t.start()
            print(f"[launcher] Will kill trader {self.fault_kill_target} after {self.fault_kill_after_s}s",
                  flush=True)

        return cfg

    @staticmethod
    def _wait_port(host: str, port: int, *, timeout: float) -> bool:
        deadline = time.time() + timeout
        while time.time() < deadline:
            try:
                with socket.create_connection((host, port), timeout=0.3):
                    return True
            except OSError:
                time.sleep(0.05)
        return False

    def kill_trader(self, trader_id: int) -> bool:
        with self._proc_lock:
            p = self.trader_procs.get(trader_id)
        if p is None:
            return False
        try:
            p.kill()
        except Exception:
            return False
        with self._proc_lock:
            self.trader_procs.pop(trader_id, None)
        print(f"[launcher] Killed trader {trader_id}", flush=True)
        return True

    def shutdown(self) -> None:
        self._stop.set()
        # Polite shutdown notice (best effort) so peers can finish a current request,
        # then SIGKILL immediately. We learned the hard way that SIGTERM-then-wait can
        # leave Python child processes alive (signal handlers in worker threads don't
        # always interrupt blocking syscalls cleanly across all 3.x versions).
        if self.config is not None:
            for pcfg in self.config.peers:
                fire_and_forget(pcfg.endpoint.host, pcfg.endpoint.port, {"type": "SHUTDOWN"}, timeout=0.2)
            for t in self.config.traders:
                fire_and_forget(t.endpoint.host, t.endpoint.port, {"type": "SHUTDOWN"}, timeout=0.2)
            fire_and_forget(self.config.warehouse.host, self.config.warehouse.port,
                            {"type": "WH_SHUTDOWN"}, timeout=0.2)
        time.sleep(0.2)
        with self._proc_lock:
            procs = list(self.peer_procs.values()) + list(self.trader_procs.values())
            if self.warehouse_proc is not None:
                procs.append(self.warehouse_proc)
        # SIGKILL everything that's still alive.
        for p in procs:
            try:
                if p.poll() is None:
                    p.kill()
            except Exception:
                pass
        # Reap them so the OS releases the ports.
        for p in procs:
            try:
                p.wait(timeout=2.0)
            except Exception:
                pass

    # ---- control socket (autoscale + experiment hooks) ----

    def _spawn_new_trader(self) -> dict:
        if not self._spare_ports:
            return {"status": "no_ports"}
        with self._proc_lock:
            new_tid = self._next_trader_id_counter
            self._next_trader_id_counter += 1
            new_port = self._spare_ports.pop(0)
        new_ep = Endpoint(host=self.host, port=new_port)
        # Patch the config: include the new trader for any future spawn, and tell live
        # traders about it via NEW_TRADER messages so they add it to their peer list.
        assert self.config is not None
        # Update existing traders' peer list (in-memory; these are individual processes
        # already running with their own copy of the config — they learn via NEW_TRADER).
        new_trader_cfg = TraderConfig(
            trader_id=new_tid,
            endpoint=new_ep,
            peer_traders=[t.endpoint for t in self.config.traders],
        )
        self.config.traders.append(new_trader_cfg)
        cfg_json = self.config.to_json()
        proc = self._spawn(TRADER_SCRIPT, ["--trader-id", str(new_tid)], cfg_json)
        with self._proc_lock:
            self.trader_procs[new_tid] = proc
        if not self._wait_port(new_ep.host, new_ep.port, timeout=5.0):
            return {"status": "spawn_failed"}
        # Notify everyone (existing traders + all peers).
        ann = {"type": "NEW_TRADER", "trader_id": new_tid, "host": new_ep.host, "port": new_ep.port}
        for t in self.config.traders:
            if t.trader_id == new_tid:
                continue
            fire_and_forget(t.endpoint.host, t.endpoint.port, ann, timeout=0.5)
        for p in self.config.peers:
            fire_and_forget(p.endpoint.host, p.endpoint.port, ann, timeout=0.5)
        print(f"[launcher] AUTOSCALE: spawned trader {new_tid} at {new_ep.host}:{new_ep.port}", flush=True)
        return {"status": "ok", "trader_id": new_tid, "host": new_ep.host, "port": new_ep.port}

    def _handle_ctrl_conn(self, conn: socket.socket) -> None:
        try:
            try:
                conn.settimeout(5.0)
            except OSError:
                pass
            msg = recv_msg(conn)
            if not isinstance(msg, dict):
                return
            mtype = msg.get("type")
            if mtype == "SPAWN_TRADER":
                send_msg(conn, self._spawn_new_trader())
            elif mtype == "KILL_TRADER":
                ok = self.kill_trader(int(msg.get("trader_id", -1)))
                send_msg(conn, {"status": "ok" if ok else "not_found"})
            elif mtype == "GET_TRADERS":
                with self._proc_lock:
                    live = sorted(self.trader_procs.keys())
                send_msg(conn, {"status": "ok", "traders": live})
            elif mtype == "SHUTDOWN":
                send_msg(conn, {"status": "ok"})
                threading.Thread(target=self.shutdown, daemon=True).start()
            else:
                send_msg(conn, {"status": "bad_request"})
        except Exception as e:
            print(f"[launcher] ctrl error: {e}", flush=True)
        finally:
            try:
                conn.close()
            except Exception:
                pass

    def _serve_ctrl(self) -> None:
        assert self.ctrl_endpoint is not None
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind((self.ctrl_endpoint.host, self.ctrl_endpoint.port))
        srv.listen(64)
        srv.settimeout(0.5)
        while not self._stop.is_set():
            try:
                conn, _addr = srv.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            threading.Thread(target=self._handle_ctrl_conn, args=(conn,), daemon=True).start()
        try:
            srv.close()
        except Exception:
            pass


def main() -> None:
    parser = argparse.ArgumentParser(description="Trading Post launcher (HW5)")
    parser.add_argument("--mode", choices=["cacheless", "cache"], default="cache")
    parser.add_argument("--nt", type=int, default=2, help="Number of traders (default 2)")
    parser.add_argument("--nb", type=int, default=4, help="Number of buyers (default 4)")
    parser.add_argument("--ns", type=int, default=4, help="Number of sellers (default 4)")
    parser.add_argument("--base-port", type=int, default=DEFAULT_BASE_PORT)
    parser.add_argument("--ng", type=int, default=DEFAULT_NG)
    parser.add_argument("--tg", type=float, default=DEFAULT_TG)
    parser.add_argument("--heartbeat-s", type=float, default=DEFAULT_HEARTBEAT_S)
    parser.add_argument("--heartbeat-misses", type=int, default=DEFAULT_HEARTBEAT_MISSES)
    parser.add_argument("--n-buy-requests", type=int, default=100)
    parser.add_argument("--n-sell-ticks", type=int, default=0)
    parser.add_argument("--buyer-warmup-s", type=float, default=0.0)
    parser.add_argument("--buyer-think-ms", type=float, default=0.0)
    parser.add_argument("--autoscale", action="store_true")
    parser.add_argument("--autoscale-qps", type=int, default=DEFAULT_AUTOSCALE_QPS)
    parser.add_argument("--fault-kill-after-s", type=float, default=0.0)
    parser.add_argument("--fault-kill-target", type=int, default=0)
    parser.add_argument("--run-seconds", type=float, default=0.0,
                        help="If >0, shut everything down after this many seconds (otherwise wait for buyers).")
    args = parser.parse_args()

    L = Launcher(
        nt=args.nt, nb=args.nb, ns=args.ns, mode=args.mode,
        base_port=args.base_port,
        ng=args.ng, tg=args.tg,
        heartbeat_s=args.heartbeat_s, heartbeat_misses=args.heartbeat_misses,
        autoscale=args.autoscale, autoscale_qps=args.autoscale_qps,
        n_buy_requests=args.n_buy_requests, n_sell_ticks=args.n_sell_ticks,
        buyer_warmup_s=args.buyer_warmup_s, buyer_think_ms=args.buyer_think_ms,
        fault_kill_after_s=args.fault_kill_after_s, fault_kill_target=args.fault_kill_target,
    )

    def _sig(_s, _f):
        L.shutdown()
        sys.exit(0)

    signal.signal(signal.SIGINT, _sig)
    signal.signal(signal.SIGTERM, _sig)

    L.start()

    if args.run_seconds > 0:
        time.sleep(args.run_seconds)
        L.shutdown()
    else:
        # Wait until all buyers exit (their main thread finishes once n-buy-requests done).
        while True:
            with L._proc_lock:
                buyers_alive = any(
                    L.peer_procs[pid].poll() is None
                    for pid in L.peer_procs
                    if L.config is not None and any(p.peer_id == pid and p.role == "buyer" for p in L.config.peers)
                )
            if not buyers_alive:
                break
            time.sleep(0.5)
        # Give a small drain window so async operations finish.
        time.sleep(1.0)
        L.shutdown()


if __name__ == "__main__":
    main()
