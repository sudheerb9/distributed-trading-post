# measure.py — Section B experiments for HW5
#
# Three required experiments:
#   B1: throughput (goods shipped / sec) for cacheless vs cache.
#   B2: over-selling rate vs buyer:seller ratio (cache mode only).
#   B3: throughput before/during/after a trader failure (cache mode, 2 traders).
#
# Each experiment programmatically launches the system in-process via the Launcher
# class (no subprocess for the launcher itself), runs the workload for a fixed wall-
# clock budget, and scrapes stats from the warehouse + per-trader stat sockets.

from __future__ import annotations

import argparse
import json
import os
import statistics
import time
from typing import Iterable

from launcher import Launcher
from messaging import request_response


HERE = os.path.dirname(os.path.abspath(__file__))
OUT_DIR = os.path.join(HERE, "output")


def _wait_with_progress(seconds: float, label: str = "running") -> None:
    end = time.time() + seconds
    while time.time() < end:
        time.sleep(min(2.0, max(0.05, end - time.time())))


def _scrape_wh_stats(L: Launcher) -> dict:
    assert L.config is not None
    # Try a few times — under heavy load the warehouse may take a moment to free up
    # its accept loop or stats_lock.
    for attempt in range(5):
        resp = request_response(L.config.warehouse.host, L.config.warehouse.port,
                                {"type": "WH_STATS"}, timeout=10.0)
        if isinstance(resp, dict):
            return resp
        time.sleep(0.2 * (attempt + 1))
    print(f"  WARN: WH_STATS scrape failed after retries")
    return {}


def _reset_wh_stats(L: Launcher) -> None:
    assert L.config is not None
    request_response(L.config.warehouse.host, L.config.warehouse.port,
                     {"type": "WH_RESET_STATS"}, timeout=3.0)


def _scrape_trader_stats(L: Launcher) -> list[dict]:
    out: list[dict] = []
    assert L.config is not None
    for t in L.config.traders:
        # Trader may have died (FT experiment) — skip silently.
        resp = request_response(t.endpoint.host, t.endpoint.port,
                                {"type": "GET_STATS"}, timeout=1.5)
        if isinstance(resp, dict):
            out.append(resp)
    return out


# ---------- B1: throughput ----------

def experiment_b1_throughput(
    nt: int = 2,
    nb: int = 4,
    ns: int = 4,
    ng: int = 5,
    tg: float = 0.5,
    workload_s: float = 12.0,
    warmup_s: float = 2.0,
    base_port: int = 12000,
) -> dict:
    print("\n" + "=" * 60)
    print("B1 — Throughput: cacheless vs cache")
    print(f"  nt={nt} nb={nb} ns={ns} ng={ng} tg={tg} workload={workload_s}s")
    print("=" * 60)

    results: dict[str, dict] = {}
    for mode in ("cacheless", "cache"):
        L = Launcher(
            nt=nt, nb=nb, ns=ns, mode=mode,
            base_port=base_port,
            ng=ng, tg=tg,
            n_buy_requests=10**6,            # effectively unbounded
            n_sell_ticks=0,
            buyer_warmup_s=warmup_s,
            buyer_think_ms=0.0,              # max load
        )
        L.start()
        # Skip the warmup window in the throughput measurement.
        _wait_with_progress(warmup_s + 0.5)
        _reset_wh_stats(L)
        t0 = time.time()
        _wait_with_progress(workload_s)
        wall = time.time() - t0
        wh = _scrape_wh_stats(L)
        traders = _scrape_trader_stats(L)
        L.shutdown()
        time.sleep(1.5)
        base_port += 1000

        shipped = int(wh.get("shipped_total", 0))
        deposited = int(wh.get("deposited_total", 0))
        buy_attempts_at_wh = int(wh.get("buy_attempts", 0))
        oversold = int(wh.get("buy_oversold", 0))
        # Trader-side stats: how many BUY_REQUESTs the *trader* layer processed (this is
        # the workload offered to the system, regardless of where it terminates).
        trader_buy_attempts = sum(int(t.get("buy_attempts", 0)) for t in traders)
        trader_buy_ok = sum(int(t.get("buy_ok", 0)) for t in traders)
        trader_buy_undersold_at_cache = sum(int(t.get("buy_undersold_at_cache", 0)) for t in traders)
        results[mode] = {
            "shipped_per_sec": shipped / wall if wall > 0 else 0.0,
            "shipped_total": shipped,
            "deposited_total": deposited,
            "trader_buy_attempts": trader_buy_attempts,
            "trader_buy_attempts_per_sec": trader_buy_attempts / wall if wall > 0 else 0.0,
            "trader_buy_ok": trader_buy_ok,
            "trader_buy_undersold_at_cache": trader_buy_undersold_at_cache,
            "buy_attempts_at_wh": buy_attempts_at_wh,
            "wh_attempts_per_sec": buy_attempts_at_wh / wall if wall > 0 else 0.0,
            "oversold_at_wh": oversold,
            "wall_s": wall,
        }
        print(f"  [{mode}] shipped={shipped} ({shipped/wall:.1f}/s)  "
              f"deposited={deposited}  trader_buy_attempts={trader_buy_attempts} "
              f"({trader_buy_attempts/wall:.0f}/s)  wh_buy_attempts={buy_attempts_at_wh} "
              f"({buy_attempts_at_wh/wall:.0f}/s)  oversold@wh={oversold}")

    speedup = (
        results["cache"]["shipped_per_sec"] / results["cacheless"]["shipped_per_sec"]
        if results["cacheless"]["shipped_per_sec"] > 0 else float("nan")
    )
    print(f"  Cache speedup: {speedup:.2f}x")
    results["speedup"] = speedup
    return results


# ---------- B2: over-selling vs buyer:seller ratio ----------

def experiment_b2_oversell(
    ratios: Iterable[float] = (0.25, 0.5, 1.0, 2.0, 4.0, 8.0),
    n_total: int = 12,
    nt: int = 2,
    ng: int = 5,
    tg: float = 0.5,
    workload_s: float = 10.0,
    warmup_s: float = 1.0,
    base_port: int = 13000,
) -> list[dict]:
    print("\n" + "=" * 60)
    print("B2 — Over-selling rate vs buyer:seller ratio (cache mode)")
    print(f"  n_total={n_total}  nt={nt}  ng={ng}  tg={tg}  workload={workload_s}s")
    print("=" * 60)

    rows: list[dict] = []
    for ratio in ratios:
        # ratio = nb / ns. n_total is fixed.
        ns = max(1, int(round(n_total / (1 + ratio))))
        nb = max(1, n_total - ns)
        actual_ratio = nb / ns
        print(f"\n  ratio={ratio:.2f} → nb={nb} ns={ns} (actual={actual_ratio:.2f})")
        L = Launcher(
            nt=nt, nb=nb, ns=ns, mode="cache",
            base_port=base_port,
            ng=ng, tg=tg,
            n_buy_requests=10**6,
            n_sell_ticks=0,
            buyer_warmup_s=warmup_s,
            buyer_think_ms=20.0,        # small think keeps cache "interesting" instead of hot-spinning
        )
        L.start()
        _wait_with_progress(warmup_s + 0.5)
        _reset_wh_stats(L)
        t0 = time.time()
        _wait_with_progress(workload_s)
        wall = time.time() - t0
        wh = _scrape_wh_stats(L)
        traders = _scrape_trader_stats(L)
        L.shutdown()
        time.sleep(1.5)
        base_port += 1000

        # Per-trader undersell counts give us the "rejected at cache" rate, which is
        # the *under*-selling that comes for free with our chosen design. The over-sell
        # rate that B2 cares about is what the WH had to reject (cache said yes, but
        # inventory was actually gone).
        wh_buy_attempts = int(wh.get("buy_attempts", 0))
        wh_oversold = int(wh.get("buy_oversold", 0))
        cache_rejects = sum(int(t.get("buy_undersold_at_cache", 0)) for t in traders)
        attempts_total = sum(int(t.get("buy_attempts", 0)) for t in traders)
        ok_total = sum(int(t.get("buy_ok", 0)) for t in traders)

        oversell_pct = (wh_oversold / wh_buy_attempts * 100.0) if wh_buy_attempts else 0.0
        rows.append({
            "buyer_seller_ratio": actual_ratio,
            "nb": nb,
            "ns": ns,
            "wh_buy_attempts": wh_buy_attempts,
            "wh_oversold": wh_oversold,
            "oversell_pct_of_wh_attempts": oversell_pct,
            "trader_buy_attempts": attempts_total,
            "trader_buy_ok": ok_total,
            "trader_undersold_at_cache": cache_rejects,
            "shipped_per_sec": int(wh.get("shipped_total", 0)) / wall if wall > 0 else 0.0,
        })
        print(f"     wh_buy_attempts={wh_buy_attempts}  oversold@wh={wh_oversold}  "
              f"oversell%={oversell_pct:.2f}  cache_rejected={cache_rejects}  "
              f"shipped/s={rows[-1]['shipped_per_sec']:.1f}")
    return rows


# ---------- B3: throughput around a trader failure ----------

def experiment_b3_failover(
    nt: int = 2,
    nb: int = 4,
    ns: int = 4,
    ng: int = 5,
    tg: float = 0.5,
    pre_kill_s: float = 6.0,
    post_kill_s: float = 6.0,
    warmup_s: float = 2.0,
    base_port: int = 14000,
) -> dict:
    print("\n" + "=" * 60)
    print("B3 — Throughput before/after trader failure (cache mode)")
    print(f"  nt={nt} nb={nb} ns={ns} ng={ng} tg={tg} "
          f"pre_kill={pre_kill_s}s post_kill={post_kill_s}s")
    print("=" * 60)

    L = Launcher(
        nt=nt, nb=nb, ns=ns, mode="cache",
        base_port=base_port,
        ng=ng, tg=tg,
        n_buy_requests=10**6,
        n_sell_ticks=0,
        buyer_warmup_s=warmup_s,
        buyer_think_ms=0.0,
    )
    L.start()
    _wait_with_progress(warmup_s + 0.5)
    _reset_wh_stats(L)
    t_pre0 = time.time()
    _wait_with_progress(pre_kill_s)
    pre_wall = time.time() - t_pre0
    pre_wh = _scrape_wh_stats(L)
    pre_shipped = int(pre_wh.get("shipped_total", 0))

    print(f"  Killing trader 0 …")
    L.kill_trader(0)
    # Allow heartbeat detection + SOLE_TRADER broadcast to settle.
    settle = max(L.heartbeat_s * (L.heartbeat_misses + 1), 1.5)
    _wait_with_progress(settle)
    _reset_wh_stats(L)
    t_post0 = time.time()
    _wait_with_progress(post_kill_s)
    post_wall = time.time() - t_post0
    post_wh = _scrape_wh_stats(L)
    post_shipped = int(post_wh.get("shipped_total", 0))
    L.shutdown()

    pre_tput = pre_shipped / pre_wall if pre_wall > 0 else 0.0
    post_tput = post_shipped / post_wall if post_wall > 0 else 0.0
    delta_pct = ((post_tput - pre_tput) / pre_tput * 100.0) if pre_tput > 0 else 0.0
    print(f"  Pre-fail  shipped={pre_shipped}  ({pre_tput:.1f}/s) over {pre_wall:.1f}s")
    print(f"  Post-fail shipped={post_shipped}  ({post_tput:.1f}/s) over {post_wall:.1f}s")
    print(f"  Δ throughput: {delta_pct:+.1f}%")

    return {
        "pre_shipped": pre_shipped, "pre_wall": pre_wall, "pre_tput": pre_tput,
        "post_shipped": post_shipped, "post_wall": post_wall, "post_tput": post_tput,
        "delta_pct": delta_pct,
        "settle_s": settle,
    }


# ---------- A5: autoscale demonstration ----------

def experiment_a5_autoscale(
    nb: int = 8,
    ns: int = 4,
    ng: int = 5,
    tg: float = 0.5,
    workload_s: float = 30.0,
    autoscale_qps: int = 10,
    base_port: int = 15000,
) -> dict:
    print("\n" + "=" * 60)
    print("A5 — Autoscale: start with 1 trader, scale up under load")
    print(f"  nb={nb} ns={ns} qps_threshold={autoscale_qps}")
    print("=" * 60)
    L = Launcher(
        nt=1, nb=nb, ns=ns, mode="cache",
        base_port=base_port,
        ng=ng, tg=tg,
        n_buy_requests=10**6,
        n_sell_ticks=0,
        buyer_warmup_s=1.0,
        buyer_think_ms=0.0,
        autoscale=True,
        autoscale_qps=autoscale_qps,
    )
    L.start()
    initial_traders = len(L.config.traders) if L.config else 0
    _wait_with_progress(workload_s)
    final_traders = len(L.config.traders) if L.config else 0
    wh = _scrape_wh_stats(L)
    L.shutdown()
    print(f"  Initial traders={initial_traders}  Final traders={final_traders}")
    print(f"  Total shipped={wh.get('shipped_total')}")
    return {"initial_traders": initial_traders, "final_traders": final_traders,
            "shipped_total": int(wh.get("shipped_total", 0))}


# ---------- plotting ----------

def _try_plot(b1: dict, b2_rows: list[dict], b3: dict) -> None:
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        print("matplotlib not installed — skipping plots (CSV/JSON still written).")
        return

    # B1: two side-by-side bar charts. (a) goods shipped/sec — typically similar because
    # inventory production is the bottleneck. (b) WH RPCs/sec — the *real* cache benefit.
    fig, axes = plt.subplots(1, 2, figsize=(11, 4.5))
    modes = ["cacheless", "cache"]
    colors = ["0.55", "0.25"]
    ship_vals = [b1[m]["shipped_per_sec"] for m in modes]
    wh_vals = [b1[m]["wh_attempts_per_sec"] for m in modes]

    bars = axes[0].bar(modes, ship_vals, color=colors, edgecolor="k")
    axes[0].set_ylabel("Goods shipped / sec")
    axes[0].set_title("B1a: Shipping throughput")
    for b, v in zip(bars, ship_vals):
        axes[0].text(b.get_x() + b.get_width() / 2, v, f"{v:.1f}",
                     ha="center", va="bottom", fontsize=10)
    axes[0].grid(True, axis="y", alpha=0.3)

    bars = axes[1].bar(modes, wh_vals, color=colors, edgecolor="k")
    axes[1].set_ylabel("Warehouse RPCs / sec (lower is better)")
    axes[1].set_title("B1b: Warehouse load")
    for b, v in zip(bars, wh_vals):
        axes[1].text(b.get_x() + b.get_width() / 2, v, f"{v:.0f}",
                     ha="center", va="bottom", fontsize=10)
    axes[1].grid(True, axis="y", alpha=0.3)

    fig.suptitle(f"B1: Cacheless vs cache (workload={b1['cacheless']['wall_s']:.0f}s)")
    fig.tight_layout()
    fig.savefig(os.path.join(OUT_DIR, "b1_throughput.png"), dpi=160, bbox_inches="tight")
    plt.close(fig)

    # B2 line chart
    fig, ax = plt.subplots(figsize=(8, 4.4))
    rows = sorted(b2_rows, key=lambda r: r["buyer_seller_ratio"])
    xs = [r["buyer_seller_ratio"] for r in rows]
    ys = [r["oversell_pct_of_wh_attempts"] for r in rows]
    ax.plot(xs, ys, marker="o", color="0.2", linewidth=1.6)
    ax.set_xscale("log")
    ax.set_xlabel("Buyer : seller ratio (log scale)")
    ax.set_ylabel("Over-selling % (rejected by warehouse)")
    ax.set_title("B2: Over-selling vs buyer:seller ratio (cache mode)")
    ax.grid(True, alpha=0.3)
    for x, y in zip(xs, ys):
        ax.annotate(f"{y:.1f}%", xy=(x, y), xytext=(0, 6), textcoords="offset points", ha="center", fontsize=8)
    fig.tight_layout()
    fig.savefig(os.path.join(OUT_DIR, "b2_oversell.png"), dpi=160, bbox_inches="tight")
    plt.close(fig)

    # B3 bar chart
    fig, ax = plt.subplots(figsize=(7, 4.2))
    labels = ["pre-failure", "post-failure"]
    vals = [b3["pre_tput"], b3["post_tput"]]
    bars = ax.bar(labels, vals, color=["0.25", "0.55"], edgecolor="k")
    ax.set_ylabel("Goods shipped / sec")
    ax.set_title(f"B3: Throughput around trader failure (\u0394 {b3['delta_pct']:+.1f}%)")
    for b, v in zip(bars, vals):
        ax.text(b.get_x() + b.get_width() / 2, v, f"{v:.1f}", ha="center", va="bottom", fontsize=10)
    ax.grid(True, axis="y", alpha=0.3)
    fig.tight_layout()
    fig.savefig(os.path.join(OUT_DIR, "b3_failover.png"), dpi=160, bbox_inches="tight")
    plt.close(fig)
    print(f"  Plots written to {OUT_DIR}")


def _write_csvs_and_summary(b1: dict, b2_rows: list[dict], b3: dict) -> None:
    os.makedirs(OUT_DIR, exist_ok=True)

    with open(os.path.join(OUT_DIR, "b1_throughput.csv"), "w") as f:
        f.write("mode,shipped_per_sec,shipped_total,deposited_total,trader_buy_attempts,"
                "trader_buy_attempts_per_sec,trader_buy_ok,trader_buy_undersold_at_cache,"
                "wh_buy_attempts,wh_attempts_per_sec,oversold_at_wh,wall_s\n")
        for m in ("cacheless", "cache"):
            r = b1[m]
            f.write(f"{m},{r['shipped_per_sec']:.4f},{r['shipped_total']},{r['deposited_total']},"
                    f"{r['trader_buy_attempts']},{r['trader_buy_attempts_per_sec']:.2f},"
                    f"{r['trader_buy_ok']},{r['trader_buy_undersold_at_cache']},"
                    f"{r['buy_attempts_at_wh']},{r['wh_attempts_per_sec']:.2f},"
                    f"{r['oversold_at_wh']},{r['wall_s']:.3f}\n")

    with open(os.path.join(OUT_DIR, "b2_oversell.csv"), "w") as f:
        f.write("buyer_seller_ratio,nb,ns,wh_buy_attempts,wh_oversold,oversell_pct,trader_buy_attempts,"
                "trader_buy_ok,trader_undersold_at_cache,shipped_per_sec\n")
        for r in sorted(b2_rows, key=lambda r: r["buyer_seller_ratio"]):
            f.write(f"{r['buyer_seller_ratio']:.4f},{r['nb']},{r['ns']},{r['wh_buy_attempts']},"
                    f"{r['wh_oversold']},{r['oversell_pct_of_wh_attempts']:.4f},"
                    f"{r['trader_buy_attempts']},{r['trader_buy_ok']},"
                    f"{r['trader_undersold_at_cache']},{r['shipped_per_sec']:.3f}\n")

    with open(os.path.join(OUT_DIR, "b3_failover.csv"), "w") as f:
        f.write("phase,shipped,wall_s,shipped_per_sec\n")
        f.write(f"pre,{b3['pre_shipped']},{b3['pre_wall']:.3f},{b3['pre_tput']:.4f}\n")
        f.write(f"post,{b3['post_shipped']},{b3['post_wall']:.3f},{b3['post_tput']:.4f}\n")

    with open(os.path.join(OUT_DIR, "perf_results.txt"), "w") as f:
        f.write("HW5 Trading Post — Performance Results\n")
        f.write(f"Generated: {time.strftime('%Y-%m-%d %H:%M:%S')}\n\n")
        f.write("B1 — Throughput\n")
        for m in ("cacheless", "cache"):
            r = b1[m]
            f.write(f"  {m:<10s}: shipped={r['shipped_total']} ({r['shipped_per_sec']:.2f}/s)  "
                    f"trader_buy_attempts={r['trader_buy_attempts']} ({r['trader_buy_attempts_per_sec']:.0f}/s)  "
                    f"wh_attempts={r['buy_attempts_at_wh']} ({r['wh_attempts_per_sec']:.0f}/s)\n")
        f.write(f"  goods/s ratio (cache/cacheless): {b1.get('speedup', float('nan')):.2f}x\n")
        try:
            wh_offload = b1["cacheless"]["wh_attempts_per_sec"] / b1["cache"]["wh_attempts_per_sec"]
            f.write(f"  warehouse offload (cacheless WH RPCs / cache WH RPCs): {wh_offload:.1f}x\n\n")
        except (ZeroDivisionError, KeyError):
            f.write("\n")
        f.write("B2 — Over-selling vs buyer:seller ratio (cache mode)\n")
        f.write("  ratio   nb  ns  wh_attempts oversold  oversell%\n")
        for r in sorted(b2_rows, key=lambda r: r["buyer_seller_ratio"]):
            f.write(f"  {r['buyer_seller_ratio']:5.2f}  {r['nb']:>2}  {r['ns']:>2}  "
                    f"{r['wh_buy_attempts']:>11}  {r['wh_oversold']:>7}  "
                    f"{r['oversell_pct_of_wh_attempts']:6.2f}%\n")
        f.write("\nB3 — Throughput around trader failure\n")
        f.write(f"  pre  : {b3['pre_shipped']} shipped in {b3['pre_wall']:.1f}s = {b3['pre_tput']:.2f}/s\n")
        f.write(f"  post : {b3['post_shipped']} shipped in {b3['post_wall']:.1f}s = {b3['post_tput']:.2f}/s\n")
        f.write(f"  delta: {b3['delta_pct']:+.1f}%\n")

    with open(os.path.join(OUT_DIR, "all_results.json"), "w") as f:
        # Strip non-serialisable bits.
        cleaned_b1 = {k: ({**v, "trader_stats": "(omitted)"} if isinstance(v, dict) else v)
                      for k, v in b1.items()}
        json.dump({"b1": cleaned_b1, "b2": b2_rows, "b3": b3}, f, indent=2)


def main() -> None:
    parser = argparse.ArgumentParser(description="HW5 Section B experiments")
    parser.add_argument("--quick", action="store_true",
                        help="Short workloads (sanity check, ~1 min total)")
    parser.add_argument("--full", action="store_true",
                        help="Longer workloads for the report (default)")
    parser.add_argument("--only", choices=["b1", "b2", "b3", "a5", "all"], default="all")
    args = parser.parse_args()

    os.makedirs(OUT_DIR, exist_ok=True)

    if args.quick:
        b1_workload = 6.0
        b2_workload = 6.0
        b3_pre = 4.0
        b3_post = 4.0
        b2_ratios = (0.5, 1.0, 2.0, 4.0)
    else:
        b1_workload = 15.0
        b2_workload = 12.0
        b3_pre = 8.0
        b3_post = 8.0
        b2_ratios = (0.25, 0.5, 1.0, 2.0, 4.0, 8.0)

    b1: dict = {}
    b2_rows: list[dict] = []
    b3: dict = {}

    if args.only in ("b1", "all"):
        b1 = experiment_b1_throughput(workload_s=b1_workload)
    if args.only in ("b2", "all"):
        b2_rows = experiment_b2_oversell(ratios=b2_ratios, workload_s=b2_workload)
    if args.only in ("b3", "all"):
        b3 = experiment_b3_failover(pre_kill_s=b3_pre, post_kill_s=b3_post)
    if args.only == "a5":
        experiment_a5_autoscale()
        return

    if b1 and b2_rows and b3:
        _write_csvs_and_summary(b1, b2_rows, b3)
        _try_plot(b1, b2_rows, b3)
        print(f"\nAll results written to {OUT_DIR}")
    else:
        print("Partial run — skipping aggregate report.")


if __name__ == "__main__":
    main()
