from __future__ import annotations
import asyncio
import csv
import json
import random
import sys
import time
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from p2p.config import NodeConfig
from p2p.dht.lookup import IterativeLookup
from p2p.dht.routing import Contact
from p2p.dht.xor import xor_distance
from p2p.logging_setup import setup_logging
from p2p.node.node import Node

BASE_PORT = 6801
LOOKUP_COUNT = 30


def contact_of(node: Node) -> Contact:
    return Contact(
        node_id=node.identity.node_id,
        public_key=node.identity.public_key_bytes,
        host=node.config.host,
        port=node.config.port,
    )


def make_nodes(project_root: Path, n: int, base_port: int) -> list[Node]:
    nodes = []
    for i in range(n):
        cfg = NodeConfig(
            node_id=f"n{i:02d}", host="127.0.0.1", port=base_port + i,
            state_dir=str(project_root / "data" / "state" / f"e6_n{i:02d}_{base_port}"),
            protocol_version=1, max_frame_payload=1048576,
            connection_timeout=6.0, rpc_timeout=6.0,
        )
        nodes.append(Node(cfg))
    return nodes


async def start_all(nodes: list[Node]) -> None:
    for node in nodes:
        await node.start()


async def stop_all(nodes: list[Node]) -> None:
    for node in nodes:
        try:
            await node.stop()
        except Exception:
            pass

async def bootstrap_star(nodes: list[Node]) -> None:
    center = nodes[0]
    for other in nodes[1:]:
        await center.add_contact(contact_of(other))
        await other.add_contact(contact_of(center))


async def bootstrap_ring(nodes: list[Node]) -> None:
    n = len(nodes)
    for i in range(n):
        await nodes[i].add_contact(contact_of(nodes[(i + 1) % n]))


async def do_lookup(node: Node, target_id: bytes) -> dict:
    bootstrap = node.routing.all_contacts()
    if not bootstrap:
        return {"ok": False, "rpc": 0, "iters": 0, "found": 0,
                "best_xor": None, "latency": 0.0, "reason": "нет контактов"}
    lookup = IterativeLookup(
        node, target_id,
        alpha=node.config.alpha, k=node.config.lookup_k,
    )
    t0 = time.time()
    closest = await lookup.run(bootstrap)
    dt = time.time() - t0
    best = min((xor_distance(target_id, c.node_id) for c in closest),
               default=None)
    return {
        "ok": len(closest) > 0,
        "rpc": lookup.rpc_count,
        "iters": lookup.iterations,
        "found": len(closest),
        "best_xor": best,
        "latency": round(dt, 6),
    }


def measure_degrees(nodes: list[Node], n: int) -> dict:
    degrees = [len(node.routing.all_contacts()) for node in nodes]
    total = len(nodes)
    below = sum(1 for d in degrees if d < n - 1)
    frac = below / total if total else 0.0
    return {
        "n": n,
        "degrees": degrees,
        "avg_degree": round(sum(degrees) / total, 2) if total else 0,
        "max_degree": max(degrees) if degrees else 0,
        "nodes_below_n_minus_1": below,
        "frac_below": round(frac, 4),
        "non_degenerate": frac >= 0.80,
    }


async def run_lookups(nodes: list[Node], count: int,
                      rng: random.Random) -> list[dict]:
    stats = []
    for i in range(count):
        src = nodes[i % len(nodes)]
        target = rng.choice(nodes).identity.node_id
        st = await do_lookup(src, target)
        st["src"] = src.config.node_id
        st["target"] = target.hex()[:8]
        stats.append(st)
    return stats


async def main() -> None:
    project_root = Path(__file__).resolve().parents[1]
    out_dir = project_root / "data" / "check" / "E6"
    out_dir.mkdir(parents=True, exist_ok=True)
    setup_logging("e6", "INFO", project_root / "logs")
    rng = random.Random(20261225)

    results: dict[str, object] = {"checks": {}, "scenes": []}
    failures: list[str] = []

    def check(name: str, ok: bool, detail: str = "") -> None:
        results["checks"][name] = {"ok": ok, "detail": detail}
        mark = "OK " if ok else "FAIL"
        print(f"  [{mark}] {name}" + (f" — {detail}" if detail else ""))
        if not ok:
            failures.append(name)

    print("\nЗвезда, N=12")
    n_a = 12
    nodes_a = make_nodes(project_root, n_a, BASE_PORT)
    await start_all(nodes_a)
    await bootstrap_star(nodes_a)

    deg_a = measure_degrees(nodes_a, n_a)
    check("E6-3 невырожденность после bootstrap (>=80% узлов < N-1)",
          deg_a["non_degenerate"],
          f"frac={deg_a['frac_below']}, avg={deg_a['avg_degree']}, "
          f"max={deg_a['max_degree']}")

    print(f"  Выполнение {LOOKUP_COUNT} lookup (звезда)...")
    lookup_stats_a = await run_lookups(nodes_a, LOOKUP_COUNT, rng)
    ok_a = sum(1 for s in lookup_stats_a if s["ok"])
    avg_rpc = round(sum(s["rpc"] for s in lookup_stats_a) / len(lookup_stats_a), 2)
    check("E6-4 >=30 lookup выполнены", len(lookup_stats_a) >= 30,
          f"выполнено={len(lookup_stats_a)}")
    check("E6-4 lookup успешны (итеративно, из локальных таблиц)",
          ok_a >= LOOKUP_COUNT * 0.9,
          f"успех={ok_a}/{LOOKUP_COUNT}, avg_rpc={avg_rpc}")

    results["scenes"].append({
        "scene": "star_n12",
        "topology": "star", "n": n_a,
        "degrees_after_bootstrap": deg_a,
        "lookup_stats": lookup_stats_a,
        "lookup_ok": ok_a, "avg_rpc": avg_rpc,
    })

    print("  Остановка центр звезды (единая точка отказа)")
    center = nodes_a[0]
    await center.stop()
    survivors = nodes_a[1:]
    post_stats = []
    for i in range(10):
        src = survivors[i % len(survivors)]
        target = rng.choice(survivors).identity.node_id
        post_stats.append(await do_lookup(src, target))
    post_ok = sum(1 for s in post_stats if s["ok"])
    check("E6-5 lookup работает после отказа центра",
          post_ok >= len(post_stats) * 0.8,
          f"успех={post_ok}/{len(post_stats)}")
    results["scenes"][-1]["post_center_failure"] = {
        "lookup_stats": post_stats, "ok": post_ok,
    }
    await stop_all(survivors)

    print("\nКольцо, N=15")
    n_b = 15
    nodes_b = make_nodes(project_root, n_b, BASE_PORT + 100)
    await start_all(nodes_b)
    await bootstrap_ring(nodes_b)

    deg_b = measure_degrees(nodes_b, n_b)
    check("E6-3 невырожденность в кольце (>=80%)",
          deg_b["non_degenerate"],
          f"frac={deg_b['frac_below']}, avg={deg_b['avg_degree']}, "
          f"max={deg_b['max_degree']}")

    print(f"  Выполнение {LOOKUP_COUNT} lookup (кольцо)...")
    lookup_stats_b = await run_lookups(nodes_b, LOOKUP_COUNT, rng)
    ok_b = sum(1 for s in lookup_stats_b if s["ok"])
    avg_rpc_b = round(sum(s["rpc"] for s in lookup_stats_b) / len(lookup_stats_b), 2)
    check("E6-4 >=30 lookup в кольце", len(lookup_stats_b) >= 30)
    check("E6-4 lookup в кольце успешны", ok_b >= LOOKUP_COUNT * 0.9,
          f"успех={ok_b}/{LOOKUP_COUNT}, avg_rpc={avg_rpc_b}")

    results["scenes"].append({
        "scene": "ring_n15",
        "topology": "ring", "n": n_b,
        "degrees_after_bootstrap": deg_b,
        "lookup_stats": lookup_stats_b,
        "lookup_ok": ok_b, "avg_rpc": avg_rpc_b,
    })
    await stop_all(nodes_b)

    print("\nОтказы узлов")
    n_c = 12
    nodes_c = make_nodes(project_root, n_c, BASE_PORT + 200)
    await start_all(nodes_c)
    await bootstrap_star(nodes_c)

    base_stats = await run_lookups(nodes_c, 15, rng)
    base_ok = sum(1 for s in base_stats if s["ok"])
    victims = rng.sample(nodes_c, 3)
    victim_ids = {v.identity.node_id for v in victims}
    for v in victims:
        await v.stop()
    alive_c = [n for n in nodes_c if n.identity.node_id not in victim_ids]

    post_ok = 0
    post_total = 20
    for i in range(post_total):
        src = alive_c[i % len(alive_c)]
        target = rng.choice(alive_c).identity.node_id
        if (await do_lookup(src, target))["ok"]:
            post_ok += 1
    check("E6-6 lookup устойчив к отказам (>=70% успеха)",
          post_ok >= post_total * 0.70,
          f"база={base_ok}/15, после 3 отказов={post_ok}/{post_total}")

    results["scenes"].append({
        "scene": "failure_n12",
        "n": n_c,
        "victims": [v.config.node_id for v in victims],
        "baseline_ok": base_ok, "baseline_total": 15,
        "post_ok": post_ok, "post_total": post_total,
    })
    await stop_all(alive_c)

    (out_dir / "e6_results.json").write_text(
        json.dumps(results, ensure_ascii=False, indent=2), encoding="utf-8",
    )
    with open(out_dir / "e6_lookups.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["scene", "src", "target", "rpc", "iters", "found",
                    "latency", "ok"])
        for scene in results["scenes"]:
            for st in scene.get("lookup_stats", []):
                w.writerow([
                    scene["scene"], st.get("src", ""), st.get("target", ""),
                    st["rpc"], st["iters"], st["found"], st["latency"], st["ok"],
                ])
    with open(out_dir / "e6_checks.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["check", "ok", "detail"])
        for name, info in results["checks"].items():
            w.writerow([name, info["ok"], info["detail"]])

    print("\n" + "=" * 60)
    if failures:
        print(f"Проваленных проверок: {len(failures)}: {failures}")
    else:
        print(f"Все проверки E6 пройдены ({len(results['checks'])}).")
    print(f"Результаты: {out_dir / 'e6_results.json'}")
    print(f"Lookup CSV: {out_dir / 'e6_lookups.csv'}")


if __name__ == "__main__":
    asyncio.run(main())
