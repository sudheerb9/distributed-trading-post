# Phase 3 — Replicated Traders + Warehouse (COMPSCI 677 HW5)

Part of the [Distributed Trading Post](../README.md) repo. Covers **caching** (eventually consistent ledger cache, 5.8× warehouse offload) and **fault tolerance** (~40 goods/s held after killing a trader).

## What's here

- `warehouse.py` — central database process. One per system. Per-product locks, atomic state file, idempotent request log, push-based cache invalidation.
- `trader.py` — trader process. Two modes: `cacheless` (forwards every BUY/SELL to the warehouse) and `cache` (consults a local replica first, accepts on cache, lets warehouse be source of truth). Heartbeats with peer traders + `SOLE_TRADER` failover. Optional autoscale (A5) that asks the launcher to spawn another trader.
- `peer.py` — buyer or seller process. Sellers accrue `Ng` goods every `Tg` seconds. Buyers issue back-to-back BUY_REQUESTs. Reroutes on `SOLE_TRADER` / `NEW_TRADER` notices. Reuses request_id on retry so the warehouse won't double-apply.
- `launcher.py` — spawns warehouse, traders, peers (each as its own process via `subprocess.Popen` — no shared memory). On each run it writes **`logs/system_config.json`**: the full topology (warehouse, every trader, every peer with `host`/`port`, plus `Nb`/`Ns` derived from the `peers` list). That file is the assignment’s “configuration file” listing all peers and addresses. Hosts a control socket for `SPAWN_TRADER` (autoscale), `KILL_TRADER` (FT experiment), `SHUTDOWN`.
- `messaging.py` — NDJSON over raw TCP helpers.
- `config.py` — config dataclasses, JSON serialisation, **`event_timestamp()`** for log lines (`DD.MM.YYYY HH:MM:SS.cc`).
- `measure.py` — Section B experiments (B1 throughput, B2 over-selling, B3 fault tolerance, A5 autoscale).
- `run_experiments.py` — thin wrapper around `measure.py`.
- `cloud.py` — stub for the optional real-EC2 path (A5 extra credit). The local autoscale demo works without it.

## Process model

Each process is a separate OS subprocess (multiprocessing semantics — no shared Python memory). They communicate over TCP with newline-delimited JSON. Inside a process we use threads liberally (one per inbound connection, one for heartbeats, etc.).

**Spawn order (handout wording):** the assignment text says to start the warehouse, then a network of `Np` peers with `Np = Nb + Ns`. The rest of the handout also requires **`Nt` trader processes** (replicated trading posts). This launcher starts processes as: **warehouse → `Nt` traders → `Np` peers** (each peer is either a buyer or a seller). The warehouse must come first; traders always start before any peer.

## Configuration file

After choosing ports, the launcher writes **`logs/system_config.json`**: full JSON for `warehouse`, `traders` (each `endpoint`), `peers` (each `peer_id`, `role`, `endpoint`). That satisfies “a list of all peers and their addresses/ports” for your submission. Children still receive the same snapshot on stdin (first line); they do not read the file directly.

## Event logs (Gradescope)

Processes append human-readable events to **`logs/`** as **`.txt`** files with timestamps **`DD.MM.YYYY HH:MM:SS.cc`** (centiseconds), per the assignment wording:

- **`warehouse.txt`** — central database (e.g. shipped goods, **rejected buy because inventory was oversold**, stock from sellers).
- **`trader_<id>.txt`** — one file per trading post (e.g. **informed buyer *b* that no *Product* was available**, informed buyer that goods were transferred, warehouse oversold relay).
- **`peer_<id>_<role>.txt`** — buyer/seller-side trace (optional; useful for end-to-end debugging).

The same lines are printed to **stdout** (so `tee output/program_output.txt` still captures a unified stream).

## Requirements

- Python 3.10+
- Optional (for plots): `matplotlib` — see `requirements.txt`

**If `pip install` fails with *externally-managed-environment*** (Homebrew Python, some lab images), use a **virtual environment** — do not fight system Python:

```bash
cd phase3-replication
python3 -m venv .venv
source .venv/bin/activate    # Windows: .venv\Scripts\activate
python -m pip install -U pip
python -m pip install -r requirements.txt
```

Keep the venv **activated** while you run `launcher.py`, `measure.py`, etc. (same shell, or use `.venv/bin/python launcher.py ...` from `phase3-replication/`).

The core assignment runs on **stdlib only**; you only need `requirements.txt` for **`measure.py` plots** (`matplotlib`). Skip it if you only need CSV/JSON experiment output.

## Quick start

All commands assume cwd is `phase3-replication/`.

### Default run (cache mode, 2 traders, 4 buyers, 4 sellers)

This is the **cache** consistency path: traders keep a **local ledger-backed replica** of warehouse inventory. The CLI flag is **`--mode cache`**.

```bash
python3 launcher.py --mode cache --nt 2 --nb 4 --ns 4 --n-buy-requests 50 \
  --tg 0.5 --ng 5 --buyer-warmup-s 1.5 --buyer-think-ms 50
```

### Cache-less mode

```bash
python3 launcher.py --mode cacheless --nt 2 --nb 4 --ns 4 --n-buy-requests 50 \
  --tg 0.5 --ng 5 --buyer-warmup-s 1.5 --buyer-think-ms 50
```

### Fault-tolerance demo (kill trader 0 after 4s)

```bash
python3 launcher.py --mode cache --nt 2 --nb 4 --ns 4 --n-buy-requests 80 \
  --tg 0.5 --ng 5 --buyer-warmup-s 1.5 --buyer-think-ms 80 \
  --fault-kill-after-s 4.0 --fault-kill-target 0
```

You'll see the surviving trader log `Trader 0 appears dead (missed N heartbeats); declaring myself sole/alive in [...]` followed by every peer logging `SOLE_TRADER notice: keeping [...]`.

### Autoscale demo (A5)

```bash
python3 launcher.py --mode cache --nt 1 --nb 8 --ns 4 \
  --n-buy-requests 200 --buyer-think-ms 0 --autoscale --autoscale-qps 10 \
  --run-seconds 30
```

When the single trader sees > 10 req/s sustained, it asks the launcher to spawn a second trader. Peers immediately learn about it via the `NEW_TRADER` broadcast and start routing to it.

### Capture `program_output.txt`

```bash
python3 launcher.py --mode cache --nt 2 --nb 4 --ns 4 --n-buy-requests 80 \
  --tg 0.5 --ng 5 --buyer-warmup-s 1.5 --buyer-think-ms 80 \
  --fault-kill-after-s 4.0 --fault-kill-target 0 \
  2>&1 | tee output/program_output.txt
```

## Section B experiments

```bash
# Quick (~1 min total, smaller workloads, fewer ratios)
python3 measure.py --quick

# Full report run (~3-5 min)
python3 measure.py --full
# or equivalently:
python3 run_experiments.py
```

This produces in `output/`:
- `b1_throughput.{csv,png}` — cache vs cacheless goods/sec
- `b2_oversell.{csv,png}` — over-sell % vs buyer:seller ratio (cache mode)
- `b3_failover.{csv,png}` — throughput before/after killing a trader
- `perf_results.txt` — text summary
- `all_results.json` — complete raw results

Run individual experiments with `--only b1|b2|b3|a5`.

## Design notes

- **Eventual + ledger (cache mode):** Traders still use `cache_qty` for admit/deny, but those values are **replayed from a merged Lamport-ordered ledger** of warehouse commits (`ledger_ops.replay_inventory`). Each `WH_BUY` / `WH_SELL` carries a client Lamport timestamp; the warehouse assigns `lc = max(wh, remote) + 1` at commit and appends a ledger record (`ok` or `oversold`). Pushes and `WH_QUERY_ALL` / subscribe snapshots carry `ledger` / `ledger_entry`; duplicates merge by `request_id`. Warehouse inventory stays authoritative; oversold rows remain in the ledger but replay does not decrement stock.
- **Reservations**: the trader briefly reserves cache stock for an in-flight BUY, then releases it on response. Without this, several concurrent buys would each look at the cache, see plenty available, and all forward — turning concurrency into artificially-inflated over-selling. With reservations, over-selling is driven by genuine cache staleness only.
- **Idempotency**: every BUY/SELL has a globally unique `request_id`. The warehouse keeps a 4096-entry LRU of recent results. A peer that times out and retries against another trader (e.g. during failover) yields the same answer instead of double-applying.
- **Failover**: heartbeat every `T_HEARTBEAT` (default 0.5s). After `MISSES_THRESHOLD` (default 3) consecutive misses, the survivor broadcasts `SOLE_TRADER`. Peers also notice independently when a trader stops responding to direct requests and drop it from their local alive-set.
- **Process isolation**: every process is `subprocess.Popen` — no shared Python memory between trader/peer/warehouse. Inside a process, we use threads.

## Known caveats

- We use timer-based artificial kill for the FT experiment (spec-compliant).
- We don't simulate restricting CPU per trader on macOS (no `sched_setaffinity`); the throughput numbers are still meaningful since both sides face the same constraint, but absolute numbers will differ from a real cgroup-isolated run.
- Real EC2 (`cloud.py`) is wiring only — the local subprocess path exercises the same control flow and is what runs in the demo.
