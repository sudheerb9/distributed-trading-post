# Phase 1 — Flood-Routed Bazaar (COMPSCI 677 HW3)

Part of the [Distributed Trading Post](../README.md) repo. Earliest phase: unstructured P2P lookups over a structured overlay before the trading-post coordinator model.

## Overview

A peer-to-peer bazaar marketplace simulation in Python using raw TCP sockets.
Buyers flood the network with lookup messages and buy from discovered sellers.

## Files

| File | Responsibility |
|------|------------------|
| `peer.py` | Peer process: TCP server, lookup flood/relay, reply path, direct buy |
| `launcher.py` | Parent: builds topology, assigns roles, forks N peers (JSON config) |
| `measure.py` | Section B: launch clusters, collect TIMING lines, write CSVs + PNG plots |
| `run_experiments.py` | Wrapper: runs `measure.py --report` |


## Requirements

- Python 3.10+ (3.8+ should work)

## Running

### Basic run (6 peers, default)

```bash
python3 launcher.py
```

### Custom number of peers

```bash
python3 launcher.py 10
```

### Performance measurement (Section B)

```bash
python3 measure.py --report          # full report run: 1000 seq + Exp2, CSVs + two PNGs
# or flexible settings:
python3 measure.py --peers 6 --reqs 1000 --reqs2 50
```

## Design notes

- Raw TCP sockets + newline-delimited JSON
- Structured overlay: ring (+ optional chords), degree ≤ 3
- Flooding uses `seen_ids`; replies use the recorded path (no flood on return)
- Sellers protect stock with `threading.Lock`
- Each peer is a threaded server and a client (buyer loop)
