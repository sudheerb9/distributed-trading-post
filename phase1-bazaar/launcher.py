"""
launcher.py

Starts a bazaar run by forking N peer processes, assigning ports/neighbors/roles,
and feeding each peer a one-line JSON config on stdin.

"""

import sys
import os
import json
import random
import subprocess
import signal
import time
import math

PRODUCTS   = ["fish", "salt", "boar"]
BASE_PORT  = 9000
HOST       = "127.0.0.1"
PEER_SCRIPT= os.path.join(os.path.dirname(__file__), "peer.py")
LOG_DIR    = os.path.join(os.path.dirname(__file__), "logs")


# Topology builder

def build_topology(n: int) -> dict[int, list[int]]:
    """Ring with a few extra chords; degree never exceeds 3."""
    adj: dict[int, list[int]] = {i: [] for i in range(n)}

    # Ring edges (degree 2, always connected)
    for i in range(n):
        j = (i + 1) % n
        adj[i].append(j)
        adj[j].append(i)

    # Extra chords: connect i to i+2 (skip one) where degree allows
    if n >= 6:
        for i in range(0, n, 3):
            j = (i + 2) % n
            if j not in adj[i] and len(adj[i]) < 3 and len(adj[j]) < 3:
                adj[i].append(j)
                adj[j].append(i)

    return {i: sorted(set(adj[i])) for i in range(n)}


def graph_diameter(adj: dict[int, list[int]]) -> int:
    """BFS-based diameter for an unweighted undirected graph."""
    n = len(adj)
    max_dist = 0
    for src in range(n):
        dist = [-1] * n
        dist[src] = 0
        queue = [src]
        head = 0
        while head < len(queue):
            u = queue[head]; head += 1
            for v in adj[u]:
                if dist[v] == -1:
                    dist[v] = dist[u] + 1
                    queue.append(v)
        max_dist = max(max_dist, max(dist))
    return max_dist


# role assignment

def assign_roles(n: int) -> list[tuple[str, str]]:
    """
    Return a list of (role, product) pairs, length n.
    Guarantees: at least 1 buyer, at least 1 seller of each product type.
    """
    roles_products = []

    # Seed: one of each seller type + one buyer
    must_have = [("seller", p) for p in PRODUCTS] + [("buyer", random.choice(PRODUCTS))]
    random.shuffle(must_have)

    # Fill the rest randomly
    all_options = [("buyer",  random.choice(PRODUCTS)) for _ in range(n)]
    for p in PRODUCTS:
        all_options.append(("seller", p))

    result = must_have[:n]
    while len(result) < n:
        result.append(random.choice(
            [("buyer",  random.choice(PRODUCTS))] +
            [("seller", p) for p in PRODUCTS]
        ))

    random.shuffle(result)
    return result[:n]


# main

def main():
    n = int(sys.argv[1]) if len(sys.argv) > 1 else 6
    if n < 4:
        print("Need at least 4 peers for a non-trivial topology.")
        sys.exit(1)

    os.makedirs(LOG_DIR, exist_ok=True)

    # Ports: peer i → BASE_PORT + i
    ports = {i: BASE_PORT + i for i in range(n)}

    # Build topology
    adj = build_topology(n)
    diam = graph_diameter(adj)
    # HW spec: hopcount should be set lower than the graph diameter.
    # Use at least 1 hop so the buyer can contact direct neighbours.
    hopcount = max(1, diam - 1)
    print(f"[launcher] {n} peers | diameter={diam} | hopcount={hopcount}")
    for i, nbrs in adj.items():
        print(f"  peer {i}: neighbours {nbrs}")

    # Roles
    roles = assign_roles(n)
    print("[launcher] Role assignments:")
    for i, (role, prod) in enumerate(roles):
        print(f"  peer {i}: {role} ({prod})")

    # all_peers registry: peer_id → [host, port]  (JSON-serialisable)
    all_peers = {str(i): [HOST, ports[i]] for i in range(n)}

    # Launch subprocesses
    procs = []
    for i in range(n):
        role, product = roles[i]
        neighbors = [(j, HOST, ports[j]) for j in adj[i]]
        config = {
            "peer_id"  : i,
            "host"     : HOST,
            "port"     : ports[i],
            "role"     : role,
            "product"  : product,
            "neighbors": neighbors,
            "hopcount" : hopcount,
            "log_file" : os.path.join(LOG_DIR, f"peer_{i}.log"),
            "all_peers": all_peers,
        }
        cmd = [sys.executable, PEER_SCRIPT]
        proc = subprocess.Popen(
            cmd,
            stdin=subprocess.PIPE,
            text=True,
        )
        proc.stdin.write(json.dumps(config) + "\n")
        proc.stdin.flush()
        proc.stdin.close()
        procs.append(proc)
        print(f"[launcher] Started peer {i} (pid={proc.pid}) "
              f"role={role} product={product}")

    print("[launcher] All peers started. Press Ctrl-C to stop.\n")

    def shutdown(sig, frame):
        print("\n[launcher] Shutting down...")
        for p in procs:
            try:
                p.terminate()
            except Exception:
                pass
        sys.exit(0)

    signal.signal(signal.SIGINT,  shutdown)
    signal.signal(signal.SIGTERM, shutdown)

    # Wait for all children
    for p in procs:
        p.wait()


if __name__ == "__main__":
    main()
