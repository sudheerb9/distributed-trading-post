"""
measure.py — Section B performance experiments.

"""

import subprocess, sys, os, json, time, random, threading
import statistics, argparse, re, datetime, shutil

PEER_SCRIPT = os.path.join(os.path.dirname(__file__), "peer.py")
OUT_DIR     = os.path.join(os.path.dirname(__file__), "output")
LOG_DIR     = os.path.join(os.path.dirname(__file__), "logs")
ROOT        = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

PRODUCTS = ["fish", "salt", "boar"]
HOST     = "127.0.0.1"


# Topology builders

def build_topology(n: int, max_degree: int) -> dict:
    """
    Build a connected graph on n nodes where every node has at most
    max_degree neighbours.

    max_degree=1 → simple path  (0-1-2-…-n-1)
    max_degree=2 → ring         (0-1-2-…-n-1-0)
    max_degree=3 → ring + chords (every 3rd node gets one extra edge)
    """
    adj = {i: [] for i in range(n)}

    if max_degree == 1:
        # Path: each node connects only to the next one
        for i in range(n - 1):
            adj[i].append(i + 1)
            adj[i + 1].append(i)

    elif max_degree >= 2:
        # Ring
        for i in range(n):
            j = (i + 1) % n
            adj[i].append(j)
            adj[j].append(i)
        # Chords (only if max_degree == 3)
        if max_degree >= 3 and n >= 6:
            for i in range(0, n, 3):
                j = (i + 2) % n
                if (j not in adj[i]
                        and len(adj[i]) < max_degree
                        and len(adj[j]) < max_degree):
                    adj[i].append(j)
                    adj[j].append(i)

    return {i: sorted(set(adj[i])) for i in range(n)}


def graph_diameter(adj: dict) -> int:
    n = len(adj)
    max_dist = 0
    for src in range(n):
        dist = [-1] * n; dist[src] = 0; q = [src]; h = 0
        while h < len(q):
            u = q[h]; h += 1
            for v in adj[u]:
                if dist[v] < 0:
                    dist[v] = dist[u] + 1; q.append(v)
        max_dist = max(max_dist, max(dist))
    return max_dist


def assign_roles(n: int, n_buyers: int) -> list:
    """
    Assign roles to n peers.  Guarantee exactly n_buyers buyers and at least
    one seller per product type.
    """
    roles = [("seller", p) for p in PRODUCTS]          # 3 mandatory sellers
    roles += [("buyer", random.choice(PRODUCTS))] * n_buyers
    pool = [("seller", p) for p in PRODUCTS]
    while len(roles) < n:
        roles.append(random.choice(pool))
    random.shuffle(roles)
    return roles[:n]


# Cluster management

def launch_cluster(n: int, base_port: int, max_degree: int,
                   n_buyers: int, n_requests: int) -> tuple:
    """
    Fork n peer processes.  Returns (procs, latencies_list, done_event).

    latencies_list is populated in real time by monitor threads reading
    TIMING lines from each buyer's stdout.

    done_event is set when ALL buyers have finished their n_requests lookups.
    """
    os.makedirs(LOG_DIR, exist_ok=True)
    ports    = {i: base_port + i for i in range(n)}
    adj      = build_topology(n, max_degree)
    diam     = graph_diameter(adj)
    # HW spec: hopcount should be set lower than the diameter.
    hopcount = max(1, diam - 1)
    roles    = assign_roles(n, n_buyers)
    all_peers= {str(i): [HOST, ports[i]] for i in range(n)}

    latencies   : list  = []
    lat_lock             = threading.Lock()
    buyers_done          = [0]          # mutable counter
    done_event           = threading.Event()
    total_buyers         = sum(1 for r, _ in roles if r == "buyer")

    procs = []
    for i in range(n):
        role, product = roles[i]
        config = {
            "peer_id"   : i,
            "host"      : HOST,
            "port"      : ports[i],
            "role"      : role,
            "product"   : product,
            "neighbors" : [(j, HOST, ports[j]) for j in adj[i]],
            "hopcount"  : hopcount,
            "log_file"  : os.path.join(LOG_DIR, f"m{base_port}_peer{i}.log"),
            "all_peers" : all_peers,
            "n_requests": n_requests if role == "buyer" else 0,
        }
        proc = subprocess.Popen(
            [sys.executable, PEER_SCRIPT],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL, text=True, bufsize=1,
        )
        proc.stdin.write(json.dumps(config) + "\n")
        proc.stdin.flush(); proc.stdin.close()
        procs.append(proc)

        # Monitor thread: parse TIMING lines from this peer's stdout
        def monitor(p, pid=i, is_buyer=(role == "buyer")):
            for line in p.stdout:
                # TIMING peer=X req=Y product=Z lookup_ms=W.WW found=F
                m = re.search(r"lookup_ms=([\d.]+)", line)
                if m:
                    with lat_lock:
                        latencies.append(float(m.group(1)))
            # stdout EOF → process finished all n_requests and exited
            if is_buyer:
                with lat_lock:
                    buyers_done[0] += 1
                    if buyers_done[0] >= total_buyers:
                        done_event.set()

        threading.Thread(target=monitor, args=(proc,), daemon=True).start()

        # Watchdog: also set done_event when proc exits (handles crash/timeout)
        if role == "buyer":
            def watchdog(p, pid=i):
                p.wait()
                with lat_lock:
                    buyers_done[0] += 1
                    if buyers_done[0] >= total_buyers:
                        done_event.set()
            threading.Thread(target=watchdog, args=(proc,), daemon=True).start()

    return procs, latencies, done_event


def kill_cluster(procs):
    for p in procs:
        try: p.terminate()
        except: pass
    time.sleep(0.3)


def _copy_plot_to_root(name: str) -> None:
    try:
        src = os.path.join(OUT_DIR, name)
        if os.path.isfile(src):
            shutil.copyfile(src, os.path.join(ROOT, name))
    except Exception:
        pass


def write_exp1_sequential_plot_png(
    lats1: list[float],
    out_path: str,
    *,
    report_style: bool,
) -> None:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    fig, ax = plt.subplots(figsize=(10, 5))
    if lats1:
        xs = list(range(1, len(lats1) + 1))
        if report_style:
            found_xs = [i + 1 for i, l in enumerate(lats1) if l < 480]
            found_ys = [l for l in lats1 if l < 480]
            miss_xs = [i + 1 for i, l in enumerate(lats1) if l >= 480]
            miss_ys = [l for l in lats1 if l >= 480]
            ax.scatter(found_xs, found_ys, s=4, c="0.15", alpha=0.55, label="seller found")
            ax.scatter(miss_xs, miss_ys, s=4, c="0.55", alpha=0.55, label="no seller (timeout)")
            w = 50
            rm = [statistics.mean(lats1[max(0, i - w) : i + 1]) for i in range(len(lats1))]
            ax.plot(xs, rm, color="k", linewidth=1.6, label=f"rolling mean (w={w})")
            ax.axhline(
                statistics.mean(lats1),
                color="0.35",
                linestyle="--",
                linewidth=1.2,
                label=f"overall mean={statistics.mean(lats1):.0f} ms",
            )
        else:
            ax.plot(xs, lats1, color="0.25", alpha=0.7, linewidth=0.7, label="per-request")
            window = min(20, len(lats1) // 5 or 1)
            rolling = [
                statistics.mean(lats1[max(0, i - window) : i + 1]) for i in range(len(lats1))
            ]
            ax.plot(xs, rolling, color="k", linewidth=1.6, label=f"rolling avg (w={window})")
            mean_val = statistics.mean(lats1)
            ax.axhline(y=mean_val, color="0.4", linestyle="--", linewidth=1.4, label=f"mean={mean_val:.1f} ms")
        ax.set_xlabel("Request #", fontsize=11)
        ax.set_ylabel("Response time (ms)", fontsize=11)
        ax.set_title(f"Experiment 1: {len(lats1)} sequential lookups", fontsize=12)
        ax.legend(fontsize=9)
        ax.grid(True, alpha=0.3)
    fig.tight_layout()
    fig.savefig(out_path, dpi=180, bbox_inches="tight")
    plt.close(fig)


def write_exp2_neighbors_plot_png(
    out_path: str,
    *,
    report_style: bool,
    results2: dict | None = None,
    nbr_results: dict | None = None,
) -> None:
    """Figure for Experiment 2"""
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    import numpy as np

    degrees = [1, 2, 3]
    buyers_list = [1, 2, 4]
    deg_labels = ["path\n(deg=1)", "ring\n(deg=2)", "ring+chord\n(deg=3)"]
    greys = ["0.25", "0.45", "0.65"]

    fig, ax = plt.subplots(figsize=(10, 5))
    x = np.arange(len(degrees))
    width = 0.22
    offsets = [-width, 0, width]

    for idx, nb in enumerate(buyers_list):
        vals = []
        errs = []
        for deg in degrees:
            if report_style and results2 is not None:
                res = results2.get((deg, nb), (None, None, 0))
                vals.append(res[0] if res[0] else 0)
                errs.append(res[1] if res[1] else 0)
            elif nbr_results is not None:
                v = nbr_results.get((deg, nb))
                vals.append(v if v is not None else 0.0)
                errs.append(0.0)
            else:
                vals.append(0.0)
                errs.append(0.0)
        if report_style and any(e > 0 for e in errs):
            bars = ax.bar(
                x + offsets[idx],
                vals,
                width,
                yerr=errs,
                capsize=3,
                label=f'{nb} buyer{"s" if nb > 1 else ""}',
                color=greys[idx],
                alpha=0.9,
                edgecolor="k",
                linewidth=0.5,
                error_kw=dict(elinewidth=0.8, ecolor="0.2"),
            )
        else:
            bars = ax.bar(
                x + offsets[idx],
                vals,
                width,
                label=f'{nb} buyer{"s" if nb > 1 else ""}',
                color=greys[idx],
                alpha=0.9,
                edgecolor="k",
                linewidth=0.5,
            )
        for bar, val in zip(bars, vals):
            if val > 0:
                err_max = max(errs) if errs else 0
                ax.text(
                    bar.get_x() + bar.get_width() / 2,
                    bar.get_height() + err_max * 0.05 + 1,
                    f"{val:.0f}",
                    ha="center",
                    va="bottom",
                    fontsize=8,
                )

    ax.set_xticks(x)
    ax.set_xticklabels(deg_labels, fontsize=10)
    ax.set_xlabel("Topology (max neighbors per peer)", fontsize=11)
    ax.set_ylabel("Avg response time (ms)", fontsize=11)
    ax.set_title("Experiment 2: avg latency vs topology and concurrent buyers", fontsize=12)
    ax.legend(fontsize=9, title="Concurrent buyers")
    ax.grid(True, axis="y", alpha=0.3)
    fig.tight_layout()
    fig.savefig(out_path, dpi=180, bbox_inches="tight")
    plt.close(fig)


def launch_cluster_explicit_buyers(
    n: int,
    base_port: int,
    max_degree: int,
    buyer_indices: list[int],
    n_requests: int,
    tag: str = "",
) -> list[float]:
    """
    Start peers with buyers fixed at buyer_indices; remaining peers are sellers
    with one seller per product type.
    Returns all TIMING latencies (ms) from every buyer.
    """
    os.makedirs(LOG_DIR, exist_ok=True)
    adj = build_topology(n, max_degree)
    hop = max(1, graph_diameter(adj) - 1)
    ap = {str(i): [HOST, base_port + i] for i in range(n)}

    seller_indices = [i for i in range(n) if i not in buyer_indices]
    products: dict[int, str] = {}
    for idx, si in enumerate(seller_indices):
        products[si] = PRODUCTS[idx % len(PRODUCTS)]
    for bi in buyer_indices:
        products[bi] = "fish"

    procs: list = []
    buyer_procs: list = []

    for i in range(n):
        role = "buyer" if i in buyer_indices else "seller"
        cfg = dict(
            peer_id=i,
            host=HOST,
            port=base_port + i,
            role=role,
            product=products[i],
            neighbors=[(j, HOST, base_port + j) for j in adj[i]],
            hopcount=hop,
            log_file=os.path.join(LOG_DIR, f"{tag}_p{i}.log"),
            all_peers=ap,
            n_requests=n_requests if role == "buyer" else 0,
        )
        p = subprocess.Popen(
            [sys.executable, PEER_SCRIPT],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            text=True,
            bufsize=1,
        )
        p.stdin.write(json.dumps(cfg) + "\n")
        p.stdin.flush()
        p.stdin.close()
        procs.append(p)
        if role == "buyer":
            buyer_procs.append(p)

    lats: list[float] = []
    lat_lock = threading.Lock()
    remaining = [len(buyer_procs)]
    done = threading.Event()

    def read_stdout(p):
        for line in p.stdout:
            m = re.search(r"lookup_ms=([\d.]+)", line)
            if m:
                with lat_lock:
                    lats.append(float(m.group(1)))
        p.wait()
        with lat_lock:
            remaining[0] -= 1
            if remaining[0] <= 0:
                done.set()

    for p in buyer_procs:
        threading.Thread(target=read_stdout, args=(p,), daemon=True).start()

    done.wait(timeout=n_requests * len(buyer_procs) * 0.6 + 10)
    kill_cluster(procs)
    return lats


def run_report_experiments() -> None:
    """Fixed pipeline: 1000 sequential + degree×buyers sweep."""
    os.makedirs(OUT_DIR, exist_ok=True)
    os.makedirs(LOG_DIR, exist_ok=True)

    print("\n" + "=" * 60)
    print("Experiment 1 — 1000 Sequential Requests")
    print("  6 peers, max_degree=3, 1 buyer")
    print("=" * 60)

    n_req = 1000
    lats1 = launch_cluster_explicit_buyers(
        n=6,
        base_port=9700,
        max_degree=3,
        buyer_indices=[0],
        n_requests=n_req,
        tag="e1",
    )
    print(f"  Collected: {len(lats1)} latency samples")

    found = [l for l in lats1 if l < 480]
    notfound = [l for l in lats1 if l >= 480]

    if lats1:
        print(f"  Overall avg : {statistics.mean(lats1):.2f} ms")
        print(f"  Median      : {statistics.median(lats1):.2f} ms")
        print(f"  Std dev     : {statistics.stdev(lats1) if len(lats1) > 1 else 0:.2f} ms")
        print(f"  Min / Max   : {min(lats1):.2f} / {max(lats1):.2f} ms")
        if found:
            print(f"  Seller found    : {len(found)} reqs  avg={statistics.mean(found):.2f} ms")
        if notfound:
            print(f"  No seller (t/o) : {len(notfound)} reqs  avg={statistics.mean(notfound):.2f} ms")

    with open(os.path.join(OUT_DIR, "exp1_sequential.csv"), "w") as f:
        f.write("request_num,latency_ms,found\n")
        for i, l in enumerate(lats1):
            f.write(f"{i+1},{l:.3f},{'1' if l < 480 else '0'}\n")
    print("  Saved → output/exp1_sequential.csv")

    print("\n" + "=" * 60)
    print("Experiment 2 — Vary Neighbors per Peer & Concurrent Buyers")
    print("  30 requests per buyer")
    print("=" * 60)

    n_req2 = 30
    results2: dict = {}
    base2 = 9800
    port_off = 0

    for max_deg in [1, 2, 3]:
        label = {1: "path (deg=1)", 2: "ring (deg=2)", 3: "ring+chord (deg=3)"}[max_deg]
        for n_buyers in [1, 2, 4]:
            n_peers = max(6, n_buyers + 3)
            buyer_indices = list(range(n_buyers))
            bp = base2 + port_off
            port_off += n_peers + 2

            print(f"\n  deg={max_deg} ({label}), buyers={n_buyers}, peers={n_peers}")
            lats = launch_cluster_explicit_buyers(
                n=n_peers,
                base_port=bp,
                max_degree=max_deg,
                buyer_indices=buyer_indices,
                n_requests=n_req2,
                tag=f"e2_d{max_deg}_b{n_buyers}",
            )
            if lats:
                avg = statistics.mean(lats)
                std = statistics.stdev(lats) if len(lats) > 1 else 0
                results2[(max_deg, n_buyers)] = (avg, std, len(lats))
                print(f"    avg={avg:.2f} ms  std={std:.2f}  n={len(lats)}")
            else:
                results2[(max_deg, n_buyers)] = (None, None, 0)
                print("    no data")

    with open(os.path.join(OUT_DIR, "exp2_neighbors.csv"), "w") as f:
        f.write("max_degree,topology,n_buyers,avg_ms,std_ms,n_samples\n")
        labels = {1: "path", 2: "ring", 3: "ring+chord"}
        for (deg, nb), (avg, std, n) in sorted(results2.items()):
            avg_s = f"{avg:.3f}" if avg is not None else ""
            std_s = f"{std:.3f}" if std is not None else ""
            f.write(f"{deg},{labels[deg]},{nb},{avg_s},{std_s},{n}\n")
    print("\n  Saved → output/exp2_neighbors.csv")

    ts = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    with open(os.path.join(OUT_DIR, "perf_results.txt"), "w") as f:
        f.write(f"Asterix Bazaar — Performance Results\nGenerated: {ts}\n\n")
        f.write(f"Experiment 1: {len(lats1)} Sequential Requests (6 peers)\n")
        if lats1:
            f.write(f"  Overall avg : {statistics.mean(lats1):.2f} ms\n")
            f.write(f"  Median      : {statistics.median(lats1):.2f} ms\n")
            f.write(f"  Std dev     : {statistics.stdev(lats1) if len(lats1) > 1 else 0:.2f} ms\n")
            f.write(f"  Min / Max   : {min(lats1):.2f} / {max(lats1):.2f} ms\n")
            if found:
                f.write(f"  Seller found    : {len(found)} reqs, avg {statistics.mean(found):.2f} ms\n")
            if notfound:
                f.write(f"  No seller (t/o) : {len(notfound)} reqs, avg {statistics.mean(notfound):.2f} ms\n")
        f.write("\n")
        f.write("Experiment 2: Avg Latency by Topology × Concurrent Buyers\n")
        f.write(f'  {"Topology":<22} {"Buyers":>6}  {"Avg (ms)":>10}  {"Std":>8}  {"N":>5}\n')
        f.write(f'  {"-"*56}\n')
        lab = {1: "path (deg=1)", 2: "ring (deg=2)", 3: "ring+chord (deg=3)"}
        for (deg, nb), (avg, std, n) in sorted(results2.items()):
            a = f"{avg:.2f}" if avg else "N/A"
            s = f"{std:.2f}" if std else "N/A"
            f.write(f"  {lab[deg]:<22} {nb:>6}  {a:>10}  {s:>8}  {n:>5}\n")
    print("  Saved → output/perf_results.txt")

    try:
        p1 = os.path.join(OUT_DIR, "exp1_sequential.png")
        p2 = os.path.join(OUT_DIR, "exp2_neighbors.png")
        write_exp1_sequential_plot_png(lats1, p1, report_style=True)
        write_exp2_neighbors_plot_png(p2, report_style=True, results2=results2)
        print("  Plot saved → output/exp1_sequential.png")
        print("  Plot saved → output/exp2_neighbors.png")
        _copy_plot_to_root("exp1_sequential.png")
        _copy_plot_to_root("exp2_neighbors.png")
    except Exception as e:
        print(f"  Plot error: {e}")

    print("\nAll done.")


# Experiment 1 — N sequential requests, 1 buyer

def experiment1_sequential(n_peers: int, n_requests: int,
                           base_port: int) -> list:
    """
    Run one buyer for exactly n_requests sequential lookups (no sleep between
    requests).  Return list of per-request latencies in milliseconds.
    """
    print(f"\n{'='*60}")
    print(f"Experiment 1 — Sequential requests")
    print(f"  peers={n_peers}  requests={n_requests}  max_degree=3")
    print(f"{'='*60}")

    procs, latencies, done_event = launch_cluster(
        n         = n_peers,
        base_port = base_port,
        max_degree= 3,
        n_buyers  = 1,
        n_requests= n_requests,
    )

    # Wait until the buyer finishes all requests (or 5 min hard cap)
    done_event.wait(timeout=300)
    kill_cluster(procs)

    if not latencies:
        print("  WARNING: no TIMING lines received — check peer stdout.")
        return []

    avg = statistics.mean(latencies)
    med = statistics.median(latencies)
    std = statistics.stdev(latencies) if len(latencies) > 1 else 0.0
    print(f"  Completed  : {len(latencies)} requests")
    print(f"  Avg        : {avg:.2f} ms")
    print(f"  Median     : {med:.2f} ms")
    print(f"  Std dev    : {std:.2f} ms")
    print(f"  Min / Max  : {min(latencies):.2f} / {max(latencies):.2f} ms")
    return latencies


# Experiment 2 — Vary number of neighbors (max_degree ∈ {1, 2, 3})

def experiment2_vary_neighbors(n_peers: int, n_requests: int,
                                base_port: int) -> dict:
    """
    For each max_degree in {1, 2, 3} and n_concurrent_buyers in {1, 2, 4}:
        Launch the cluster, run all buyers for n_requests each, collect
        average latency.

    Returns dict: (max_degree, n_buyers) → avg_latency_ms
    """
    print(f"\n{'='*60}")
    print(f"Experiment 2 — Vary neighbors (max_degree) + concurrent buyers")
    print(f"  peers={n_peers}  requests per buyer={n_requests}")
    print(f"{'='*60}")

    results = {}
    port_offset = 0

    for max_degree in [1, 2, 3]:
        degree_label = {1: "path (1)", 2: "ring (2)", 3: "ring+chord (3)"}[max_degree]
        for n_buyers in [1, 2, 4]:
            # Need enough peers: at least 3 sellers + n_buyers
            actual_n = max(n_peers, n_buyers + 3)
            bp = base_port + port_offset
            port_offset += actual_n + 2

            print(f"\n  max_degree={max_degree} ({degree_label}), "
                  f"n_buyers={n_buyers}, peers={actual_n} ...")

            procs, latencies, done_event = launch_cluster(
                n          = actual_n,
                base_port  = bp,
                max_degree = max_degree,
                n_buyers   = n_buyers,
                n_requests = n_requests,
            )
            done_event.wait(timeout=300)
            kill_cluster(procs)
            time.sleep(0.5)

            if latencies:
                avg = statistics.mean(latencies)
                results[(max_degree, n_buyers)] = avg
                print(f"     avg={avg:.2f} ms  ({len(latencies)} total requests)")
            else:
                results[(max_degree, n_buyers)] = None
                print(f"     no data")

    return results

# Save results + plot

def save_and_plot(seq_lats: list, nbr_results: dict,
                  n_requests: int):
    os.makedirs(OUT_DIR, exist_ok=True)
    ts = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    # CSV files
    with open(os.path.join(OUT_DIR, "exp1_sequential.csv"), "w") as f:
        f.write("request_num,latency_ms\n")
        for i, l in enumerate(seq_lats):
            f.write(f"{i+1},{l:.3f}\n")

    with open(os.path.join(OUT_DIR, "exp2_neighbors.csv"), "w") as f:
        f.write("max_degree,n_buyers,avg_latency_ms\n")
        for (deg, nb), avg in sorted(nbr_results.items()):
            f.write(f"{deg},{nb},{avg:.3f}\n" if avg is not None else f"{deg},{nb},\n")

    # Short text summary (easy to paste into the report)
    with open(os.path.join(OUT_DIR, "perf_results.txt"), "w") as f:
        f.write(f"Asterix Bazaar performance summary\nRun time: {ts}\n\n")

        f.write(f"Experiment 1: {n_requests} sequential lookups\n")
        if seq_lats:
            avg = statistics.mean(seq_lats)
            med = statistics.median(seq_lats)
            std = statistics.stdev(seq_lats) if len(seq_lats) > 1 else 0
            f.write(f"  Completed  : {len(seq_lats)}\n")
            f.write(f"  Avg        : {avg:.2f} ms\n")
            f.write(f"  Median     : {med:.2f} ms\n")
            f.write(f"  Std dev    : {std:.2f} ms\n")
            f.write(f"  Min / Max  : {min(seq_lats):.2f} / {max(seq_lats):.2f} ms\n\n")

        f.write("Experiment 2: avg latency vs topology and concurrent buyers\n")
        f.write(f"  {'Topology':<20} {'Buyers':>6}  {'Avg (ms)':>10}\n")
        f.write(f"  {'-'*40}\n")
        labels = {1: "path (deg=1)", 2: "ring (deg=2)", 3: "ring+chord (deg=3)"}
        for (deg, nb), avg in sorted(nbr_results.items()):
            val = f"{avg:.2f}" if avg is not None else "N/A"
            f.write(f"  {labels[deg]:<20} {nb:>6}  {val:>10}\n")

    print(f"\nResults saved → {OUT_DIR}/perf_results.txt")

    # Plots: two separate PNGs (easier for LaTeX / larger per figure)
    try:
        p1 = os.path.join(OUT_DIR, "exp1_sequential.png")
        p2 = os.path.join(OUT_DIR, "exp2_neighbors.png")
        write_exp1_sequential_plot_png(seq_lats, p1, report_style=False)
        write_exp2_neighbors_plot_png(p2, report_style=False, nbr_results=nbr_results)
        print(f"Plot saved → {p1}")
        print(f"Plot saved → {p2}")
        _copy_plot_to_root("exp1_sequential.png")
        _copy_plot_to_root("exp2_neighbors.png")
    except Exception as e:
        print(f"Plot skipped: {e}")


# Entry point

def main():
    parser = argparse.ArgumentParser(
        description="Bazaar performance measurement (Section B)")
    parser.add_argument(
        "--report",
        action="store_true",
        help="Run fixed report experiments (1000 seq + Exp2×30, explicit buyers, "
        "richer CSV/plot). Same as the old run_experiments.py.",
    )
    parser.add_argument("--peers",     type=int, default=6,
                        help="Number of peers in the network (default 6)")
    parser.add_argument("--reqs",      type=int, default=1000,
                        help="Sequential requests for Exp 1 (default 1000)")
    parser.add_argument("--reqs2",     type=int, default=50,
                        help="Requests per buyer for Exp 2 (default 50)")
    parser.add_argument("--base-port", type=int, default=9300)
    args = parser.parse_args()

    if args.report:
        run_report_experiments()
        return

    # Experiment 1
    seq_lats = experiment1_sequential(
        n_peers    = args.peers,
        n_requests = args.reqs,
        base_port  = args.base_port,
    )

    # Experiment 2
    nbr_results = experiment2_vary_neighbors(
        n_peers    = args.peers,
        n_requests = args.reqs2,
        base_port  = args.base_port + 50,
    )

    save_and_plot(seq_lats, nbr_results, args.reqs)
    print("\nDone.")


if __name__ == "__main__":
    main()
