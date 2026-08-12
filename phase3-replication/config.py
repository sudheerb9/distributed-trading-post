# config.py
#
# Central place for tunables and config dataclasses. Everything in the system reads its
# parameters from one of these objects, so experiments can override them in one place.

from __future__ import annotations

from dataclasses import dataclass, field, asdict
from datetime import datetime
from typing import Literal
import json


def event_timestamp() -> str:
    """HW5-style log prefix: DD.MM.YYYY HH:MM:SS.cc (centiseconds)."""
    now = datetime.now()
    centi = now.microsecond // 10000
    return now.strftime("%d.%m.%Y %H:%M:%S") + f".{centi:02d}"


PRODUCTS = ["fish", "salt", "boar"]
PRICES = {"fish": 10.0, "salt": 5.0, "boar": 20.0}

# Defaults (overridable from CLI / launcher)
DEFAULT_HOST = "127.0.0.1"
DEFAULT_BASE_PORT = 11000
DEFAULT_NG = 5            # goods accrued per tick (sellers)
DEFAULT_TG = 2.0          # seconds between accrual ticks
DEFAULT_HEARTBEAT_S = 0.5
DEFAULT_HEARTBEAT_MISSES = 3
DEFAULT_AUTOSCALE_QPS = 30  # if a single trader sustains > this many req/s, ask launcher to scale up


@dataclass
class Endpoint:
    host: str
    port: int

    def to_tuple(self) -> tuple[str, int]:
        return (self.host, self.port)


@dataclass
class TraderConfig:
    trader_id: int
    endpoint: Endpoint
    peer_traders: list[Endpoint] = field(default_factory=list)


@dataclass
class PeerConfig:
    peer_id: int
    endpoint: Endpoint
    role: Literal["buyer", "seller"]
    product: str            # for sellers: what they accrue & deposit; for buyers: preferred product (still randomized per request)


@dataclass
class SystemConfig:
    host: str
    warehouse: Endpoint
    launcher_ctrl: Endpoint           # control port the launcher listens on (autoscale RPC)
    traders: list[TraderConfig]
    peers: list[PeerConfig]
    mode: Literal["cacheless", "cache"]
    ng: int = DEFAULT_NG
    tg: float = DEFAULT_TG
    heartbeat_s: float = DEFAULT_HEARTBEAT_S
    heartbeat_misses: int = DEFAULT_HEARTBEAT_MISSES
    autoscale_qps: int = DEFAULT_AUTOSCALE_QPS
    autoscale: bool = False
    fault_kill_after_s: float = 0.0   # >0 means kill trader 0 after this many seconds (FT experiment)
    fault_kill_target: int = 0
    n_buy_requests: int = 100         # per buyer
    n_sell_ticks: int = 0             # 0 = run forever; >0 = stop after this many accrual ticks per seller
    buyer_warmup_s: float = 0.0       # buyers sleep this long before issuing their first request
    buyer_think_ms: float = 0.0       # buyers sleep this many ms between requests
    state_dir: str = ""               # warehouse-side persistence
    log_dir: str = ""

    def to_json(self) -> str:
        # Used to ship a snapshot of the config to each child process via stdin.
        return json.dumps(asdict(self))

    @classmethod
    def from_json(cls, s: str) -> "SystemConfig":
        data = json.loads(s)
        data["warehouse"] = Endpoint(**data["warehouse"])
        data["launcher_ctrl"] = Endpoint(**data["launcher_ctrl"])
        data["traders"] = [
            TraderConfig(
                trader_id=t["trader_id"],
                endpoint=Endpoint(**t["endpoint"]),
                peer_traders=[Endpoint(**e) for e in t.get("peer_traders", [])],
            )
            for t in data["traders"]
        ]
        data["peers"] = [
            PeerConfig(
                peer_id=p["peer_id"],
                endpoint=Endpoint(**p["endpoint"]),
                role=p["role"],
                product=p["product"],
            )
            for p in data["peers"]
        ]
        return cls(**data)
