from __future__ import annotations
import asyncio
import csv
import hashlib
import json
import os
import random
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from p2p.config import NodeConfig
from p2p.dht.lookup import IterativeLookup
from p2p.dht.record import create_signed_record
from p2p.dht.routing import Contact
from p2p.logging_setup import setup_logging
from p2p.node.node import Node
from p2p.tunnel.route import Hop

BASE_PORT = 7401
SEED = 20261225

SERIES = ["convergence", "lookups", "holder_failure", "relay_failure",
          "transfers"]

def contact_of(node: Node) -> Contact:
    return Contact(
        node_id=node.identity.node_id,
        public_key=node.identity.public_key_bytes,
        host=node.config.host,
        port=node.config.port,
    )


def hop_of(node: Node) -> Hop:
    return Hop(
        node_id=node.identity.node_id,
        host=node.config.host,
        port=node.config.port,
    )

def make_node(project_root: Path, name: str, port: int) -> Node:
    cfg = NodeConfig(
        node_id=name, host="127.0.0.1", port=port,
        state_dir=str(project_root / "data" / "state" / f"exp_{name}"),
        protocol_version=1, max_frame_payload=1048576,
        connection_timeout=6.0, rpc_timeout=6.0,
    )
    return Node(cfg)

async def stop_all(nodes: list[Node]) -> None:
    for node in nodes:
        try:
            await node.stop()
        except Exception:
            pass

async def do_lookup(node: Node, target_id: bytes) -> dict:
    bootstrap = node.routing.all_contacts()
    if not bootstrap:
        return {"ok": False, "iters": 0, "rpc": 0, "found": 0,
                "latency_ms": 0.0}
    lookup = IterativeLookup(
        node, target_id,
        alpha=node.config.alpha, k=node.config.lookup_k,
    )
    t0 = time.time()
    closest = await lookup.run(bootstrap)
    return {
        "ok": len(closest) > 0,
        "iters": lookup.iterations,
        "rpc": lookup.rpc_count,
        "found": len(closest),
        "latency_ms": round((time.time() - t0) * 1000.0, 3),
    }

def write_csv(path: Path, rows: list[dict]) -> None:
    if not rows:
        path.write_text("", encoding="utf-8")
        return
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)

def percentile(values: list[float], q: float) -> float | None:
    if not values:
        return None
    s = sorted(values)
    if len(s) == 1:
        return s[0]
    pos = q * (len(s) - 1)
    lo = int(pos)
    hi = min(lo + 1, len(s) - 1)
    frac = pos - lo
    return s[lo] * (1 - frac) + s[hi] * frac


def compute_stats(rows: list[dict], numeric_cols: list[str]) -> list[dict]:
    stats = []
    for col in numeric_cols:
        values = [float(r[col]) for r in rows
                  if r.get(col) not in (None, "", "None")]
        if not values:
            continue
        stats.append({
            "metric": col,
            "n": len(values),
            "mean": round(sum(values) / len(values), 4),
            "median": round(percentile(values, 0.5), 4),
            "p95": round(percentile(values, 0.95), 4),  # E8-7
            "min": round(min(values), 4),
            "max": round(max(values), 4),
        })
    return stats


NUMERIC_COLS = {
    "convergence_raw.csv": ["iters", "rpc", "found", "latency_ms"],
    "lookups_raw.csv": ["iters", "rpc", "found", "latency_ms"],
    "holder_failure_raw.csv": ["holders_before", "latency_ms"],
    "relay_failure_raw.csv": ["recovery_ms", "relays_new"],
    "transfers_raw.csv": ["size_bytes", "blocks", "duration_ms", "retries"],
}


async def series_convergence(project_root: Path, raw_dir: Path,
                             rng: random.Random) -> list[dict]:
    rows = []
    n = 10
    for run in range(5):
        port = BASE_PORT + run * 100
        nodes = [make_node(project_root, f"c{run}_{i:02d}", port + i)
                 for i in range(n)]
        for nd in nodes:
            await nd.start()
        for other in nodes[1:]:
            await nodes[0].add_contact(contact_of(other))
            await other.add_contact(contact_of(nodes[0]))
        for i, src in enumerate(nodes):
            target = rng.choice(nodes).identity.node_id
            st = await do_lookup(src, target)
            rows.append({
                "run": run, "node": src.config.node_id,
                "target": target.hex()[:8],
                "ok": int(st["ok"]), **{k: st[k] for k in
                                        ("iters", "rpc", "found",
                                         "latency_ms")},
            })
        await stop_all(nodes)
        ok_count = sum(r["ok"] for r in rows if r["run"] == run)
        print(f"  convergence run {run}: успех {ok_count}/{n}")
    write_csv(raw_dir / "convergence_raw.csv", rows)
    return rows

async def series_lookups(project_root: Path, raw_dir: Path,
                         rng: random.Random) -> list[dict]:
    rows = []
    n = 12
    port = BASE_PORT + 500
    nodes = [make_node(project_root, f"l{i:02d}", port + i)
             for i in range(n)]
    for nd in nodes:
        await nd.start()
    for i in range(n):
        await nodes[i].add_contact(contact_of(nodes[(i + 1) % n]))
    for i in range(12):
        src = nodes[i % n]
        await do_lookup(src, rng.choice(nodes).identity.node_id)
    for i in range(30):
        src = nodes[i % n]
        target = rng.choice(nodes).identity.node_id
        st = await do_lookup(src, target)
        rows.append({
            "idx": i, "src": src.config.node_id,
            "target": target.hex()[:8],
            "ok": int(st["ok"]), **{k: st[k] for k in
                                    ("iters", "rpc", "found",
                                     "latency_ms")},
        })
    await stop_all(nodes)
    ok_count = sum(r["ok"] for r in rows)
    print(f"  lookups: успех {ok_count}/30")
    write_csv(raw_dir / "lookups_raw.csv", rows)
    return rows

async def series_holder_failure(project_root: Path, raw_dir: Path,
                                rng: random.Random) -> list[dict]:
    rows = []
    n = 8
    for run in range(5):
        port = BASE_PORT + 600 + run * 100
        nodes = [make_node(project_root, f"h{run}_{i}", port + i)
                 for i in range(n)]
        for nd in nodes:
            await nd.start()
        for a in nodes:
            for b in nodes:
                if a is not b:
                    await a.add_contact(contact_of(b))
        owner = nodes[0]
        record = create_signed_record(
            owner.identity, host=owner.config.host, port=owner.config.port,
            sequence_number=1, ttl_seconds=3600,
        )
        stored = await owner.store_replicated(record, r=3)
        holders = [nd for nd in nodes[1:]
                   if record.owner_id in nd.storage]
        victim = holders[0] if holders else nodes[1]
        await victim.stop()
        searcher = nodes[-1]
        t0 = time.time()
        found_record = await searcher.find_value_replicated(
            record.owner_id, r=3,
        )
        latency = (time.time() - t0) * 1000.0

        rows.append({
            "run": run,
            "holders_before": stored,
            "holders_after": max(0, stored - 1),
            "killed": victim.config.node_id,
            "found": int(found_record is not None),
            "latency_ms": round(latency, 3),
        })
        await stop_all([nd for nd in nodes if nd is not victim])
        print(f"  holder_failure run {run}: хранителей={stored}, "
              f"найден={found_record is not None}")
    write_csv(raw_dir / "holder_failure_raw.csv", rows)
    return rows

async def series_relay_failure(project_root: Path, raw_dir: Path,
                               rng: random.Random) -> list[dict]:
    rows = []
    names = ["t_init", "t_r1", "t_r2", "t_r3", "t_r4", "t_dest"]
    for run in range(5):
        port = BASE_PORT + 1100 + run * 100
        nodes = [make_node(project_root, f"{names[i]}_{run}", port + i)
                 for i in range(len(names))]
        for nd in nodes:
            await nd.start()
        for a in nodes:
            for b in nodes:
                if a is not b:
                    await a.add_contact(contact_of(b))

        init, dest = nodes[0], nodes[-1]
        session = await init.tunnel_build(hop_of(dest), min_relays=2)
        used = [h.node_id for h in session.route.relays]
        victim = next(nd for nd in nodes[1:-1]
                      if nd.identity.node_id in used)
        await victim.stop()

        text = f"проверка отказа ретранслятора run={run}"
        t0 = time.time()
        try:
            rec = await init.tunnel_send_via(session, text, timeout=15.0)
            delivered = rec["ack_status"] == "delivered"
        except Exception:
            delivered = False
        recovery_ms = (time.time() - t0) * 1000.0

        active = init.tunnel_manager.active_sessions()
        new_ids = [h.node_id for h in active[0].route.relays] if active else []
        rows.append({
            "run": run,
            "killed": victim.config.node_id,
            "delivered": int(delivered),
            "recovery_ms": round(recovery_ms, 3),
            "dead_excluded": int(victim.identity.node_id not in new_ids),
            "relays_new": len(new_ids),
        })
        await stop_all([nd for nd in nodes if nd is not victim])
        print(f"  relay_failure run {run}: доставлено={delivered}, "
              f"исключён={victim.identity.node_id not in new_ids}")
    write_csv(raw_dir / "relay_failure_raw.csv", rows)
    return rows

async def series_transfers(project_root: Path, raw_dir: Path,
                           rng: random.Random) -> list[dict]:
    rows = []
    port = BASE_PORT + 1600
    nodes = [make_node(project_root, "xf_send", port),
             make_node(project_root, "xf_recv", port + 1)]
    for nd in nodes:
        await nd.start()
    sender, dest = nodes
    await sender.add_contact(contact_of(dest))
    await dest.add_contact(contact_of(sender))

    sizes = [8 * 1024, 32 * 1024, 128 * 1024, 512 * 1024]
    for i in range(30):
        size = sizes[i % len(sizes)]
        block = os.urandom(16 * 1024)
        data = (block + os.urandom(size))[:size]

        t0 = time.time()
        stats = await sender.send_file(
            hop_of(dest), data, f"file_{i:02d}.bin",
            block_size=16 * 1024, timeout=15.0,
        )
        duration = (time.time() - t0) * 1000.0
        received = dest.received_files.get(bytes.fromhex(stats["file_id"]))
        rows.append({
            "idx": i,
            "size_bytes": size,
            "blocks": stats["total_blocks"],
            "unique_blocks": stats["unique_blocks"],
            "duration_ms": round(duration, 3),
            "retries": stats["retries"],
            "integrity_ok": int(received == data),
            "root_sha256": stats["file_id"][:16],
        })
        dest.received_files.clear()  
    await stop_all(nodes)
    ok_count = sum(r["integrity_ok"] for r in rows)
    print(f"  transfers: целостность {ok_count}/30")
    write_csv(raw_dir / "transfers_raw.csv", rows)
    return rows

def build_manifest(raw_dir: Path, exp_dir: Path) -> dict:
    files = []
    for path in sorted(raw_dir.glob("*.csv")):
        data = path.read_bytes()
        lines = data.decode("utf-8").count("\n")
        files.append({
            "name": path.name,
            "path": str(path.relative_to(exp_dir.parent.parent)),
            "sha256": hashlib.sha256(data).hexdigest(),
            "bytes": len(data),
            "lines": max(0, lines - 1),  
        })
    manifest = {
        "generated_at": time.time(),
        "files": files,
    }
    (exp_dir / "manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8",
    )
    return manifest


def build_stats(raw_dir: Path, exp_dir: Path) -> list[dict]:
    all_stats = []
    for name, cols in NUMERIC_COLS.items():
        path = raw_dir / name
        if not path.exists():
            continue
        with open(path, encoding="utf-8") as f:
            rows = list(csv.DictReader(f))
        series_stats = compute_stats(rows, cols)
        for s in series_stats:
            s["series"] = name.replace("_raw.csv", "")
        all_stats.extend(series_stats)
    with open(raw_dir / "convergence_raw.csv", encoding="utf-8") as f:
        conv = list(csv.DictReader(f))
    if conv:
        ok = sum(int(r["ok"]) for r in conv)
        all_stats.append({
            "series": "convergence", "metric": "success_rate",
            "n": len(conv), "mean": round(ok / len(conv), 4),
            "median": round(ok / len(conv), 4),
            "p95": round(ok / len(conv), 4),
            "min": round(ok / len(conv), 4), "max": round(ok / len(conv), 4),
        })
    (exp_dir / "stats.json").write_text(
        json.dumps(all_stats, ensure_ascii=False, indent=2), encoding="utf-8",
    )
    with open(exp_dir / "stats.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["series", "metric", "n", "mean",
                                          "median", "p95", "min", "max"])
        w.writeheader()
        w.writerows(all_stats)
    return all_stats

def main() -> None:
    project_root = Path(__file__).resolve().parents[1]
    exp_dir = project_root / "data" / "experiment"
    raw_dir = exp_dir / "raw"
    raw_dir.mkdir(parents=True, exist_ok=True)
    setup_logging("experiment", "INFO", project_root / "logs")
    rng = random.Random(SEED)
    plan = {
        "generated_at": time.time(),
        "seed": SEED,
        "base_port": BASE_PORT,
        "series": {
            "convergence": {
                "runs": 5, "n_nodes": 10, "topology": "star",
                "metric": "успех/итерации/RPC/задержка lookup из каждого узла",
            },
            "lookups": {
                "count": 30, "n_nodes": 12, "topology": "ring+warmup",
                "metric": "задержка/RPC/итерации lookup",
            },
            "holder_failure": {
                "runs": 5, "n_nodes": 8, "replication_r": 3,
                "metric": "запись находится после отказа хранителя",
            },
            "relay_failure": {
                "runs": 5, "n_nodes": 6, "min_relays": 2,
                "metric": "доставка после отказа ретранслятора туннеля",
            },
            "transfers": {
                "count": 30, "sizes_bytes": [8192, 32768, 131072, 524288],
                "block_size": 16384,
                "metric": "целостность SHA-256, задержка, повторы",
            },
        },
        "outputs": {
            "raw": "data/experiment/raw/*.csv",
            "manifest": "data/experiment/manifest.json",
            "stats": "data/experiment/stats.json|stats.csv",
        },
    }
    (exp_dir / "plan.json").write_text(
        json.dumps(plan, ensure_ascii=False, indent=2), encoding="utf-8",
    )
    print("План эксперимента (E8-1):", exp_dir / "plan.json")
    print("\nСерия 1/5: convergence (5 прогонов)")
    asyncio.run(series_convergence(project_root, raw_dir, rng))
    print("\nСерия 2/5: lookups (30 шт)")
    asyncio.run(series_lookups(project_root, raw_dir, rng))
    print("\nСерия 3/5: holder_failure (5 прогонов)")
    asyncio.run(series_holder_failure(project_root, raw_dir, rng))
    print("\nСерия 4/5: relay_failure (5 прогонов)")
    asyncio.run(series_relay_failure(project_root, raw_dir, rng))
    print("\nСерия 5/5: transfers (30 передач)")
    asyncio.run(series_transfers(project_root, raw_dir, rng))
    manifest = build_manifest(raw_dir, exp_dir)
    stats = build_stats(raw_dir, exp_dir)
    print(f"\nМанифест (E8-2): {len(manifest['files'])} файлов")
    print(f"Статистика (E8-5/E8-7): {len(stats)} метрик, "
          f"включая p95")


if __name__ == "__main__":
    main()
