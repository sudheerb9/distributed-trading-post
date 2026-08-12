# Phase 2 — Single Coordinator Trading Post (COMPSCI 677 HW4)

Part of the [Distributed Trading Post](../README.md) repo. Covers **ordering and recovery**: bully election, vector clocks, deterministic tie-breaking, and disk snapshots so a new coordinator can resume mid-queue.

## Overview

A peer-to-peer trading post simulation in Python using raw TCP sockets.

- Peers elect a single **coordinator/trader** (bully election).
- Sellers **deposit** goods with the trader.
- Buyers submit **buy requests** to the trader.
- The trader allocates inventory fairly using **vector clocks** and credits sellers (minus commission).
- Trader state is persisted to disk so re-election does not lose inventory/accounts.

## Files

| File | Responsibility |
|------|------------------|
| `peer.py` | Peer process: TCP server/client, bully election, trader logic, vector clocks |
| `launcher.py` | Parent: builds topology, assigns buyer/seller/both roles, forks N peers |
| `measure.py` | Performance experiments (baseline + trader resignation/re-election) |
| `run_experiments.py` | Wrapper for `python3 measure.py --report` |
| `state/` | Trader snapshot/journal files (persistent market state) |


## Requirements

- Python 3.10+ (3.8+ should work)
- Optional (for plots): `matplotlib` (see `requirements.txt`)

## Running

All commands below assume your working directory is `phase2-coordinator/`. From the repository root, use `python3 phase2-coordinator/launcher.py`.

### Basic run (6 peers)

```bash
python3 launcher.py
```

### Custom number of peers + requests per buyer

```bash
python3 launcher.py 10 --requests 200
```

### Trader resignation / re-election demo

```bash
python3 launcher.py 6 --requests 200 --resign-after 2
```

### Capture the required `program_output.txt`

The Homework asks for a `.txt` file containing the program output. This command both prints to the terminal and writes the file:

```bash
python3 launcher.py 6 --requests 200 --resign-after 2 2>&1 | tee output/program_output.txt
```

### Performance measurement (Section B)

If you are re-running experiments multiple times, do a quick cleanup first:
1) kill any leftover peer processes (avoids port conflicts), and
2) clear experiment state (otherwise the persisted snapshot/journal grows and the re-election experiment can get slower over time).

```bash
pkill -f "phase2-coordinator/peer.py" || true
rm -rf state/e1_baseline state/e2_reelection state/e2_resign
```

If you want PNG plots, install matplotlib first:

```bash
python3 -m pip install -r requirements.txt
```

Then run:

```bash
python3 measure.py --report
```

This writes results to `output/` (CSVs + `perf_results.txt`) and will also attempt to write PNG plots.

## Design notes (high level)

- Raw TCP sockets + newline-delimited JSON
- Structured overlay: ring (+ optional chords), degree ≤ 3 (passed to peers; no neighbor discovery needed)
- Bully leader election: highest peer ID becomes coordinator (trader)
- Vector clocks for fair ordering of buy requests at the trader (deterministic tie-break for concurrent events)
- Persistent trader state: snapshot + journal in `state/`
