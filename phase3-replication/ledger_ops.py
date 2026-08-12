# ledger_ops.py — total order + replay for Lamport-backed transaction ledgers
from __future__ import annotations


def sort_key(e: dict) -> tuple[int, int, str]:
    return (int(e["lc"]), int(e["issuer"]), str(e.get("request_id", "")))


def sorted_ledger(entries: list[dict]) -> list[dict]:
    return sorted(entries, key=sort_key)


def replay_inventory(ledger_entries: list[dict], products: list[str]) -> tuple[dict[str, int], dict[str, int]]:
    """Derive per-product quantity and monotonic version from committed ledger only."""
    inv = {p: 0 for p in products}
    ver = {p: 0 for p in products}
    for e in sorted_ledger(ledger_entries):
        if e.get("status") == "bad_request":
            continue
        op = str(e.get("op", ""))
        p = str(e.get("product", ""))
        if p not in inv:
            continue
        st = str(e.get("status", ""))
        if op == "sell" and st == "ok":
            q = int(e.get("filled_qty", e.get("qty_req", 0)))
            inv[p] += q
            ver[p] += 1
        elif op == "buy":
            if st == "ok":
                q = int(e.get("filled_qty", 0))
                inv[p] -= q
                ver[p] += 1
    return inv, ver


def totals_from_ledger(ledger_entries: list[dict]) -> tuple[int, int]:
    shipped = deposited = 0
    for e in sorted_ledger(ledger_entries):
        if str(e.get("status")) != "ok":
            continue
        if str(e.get("op")) == "buy":
            shipped += int(e.get("filled_qty", 0))
        elif str(e.get("op")) == "sell":
            deposited += int(e.get("filled_qty", e.get("qty_req", 0)))
    return shipped, deposited
