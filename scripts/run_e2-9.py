from __future__ import annotations
import asyncio
import csv
import json
import random
import statistics
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from p2p.config import NodeConfig
from p2p.dht.lookup import IterativeLookup
from p2p.dht.routing import Contact
from p2p.logging_setup import setup_logging
from p2p.node.node import Node

NODES = 12
LOOKUPS = 12
BASE_PORT = 5600
SEED = 42

def make_contact(node: Node) -> Contact:
    return Contact(
        node_id=node.identity.node_id,
        public_key=node.identity.public_key_bytes,
        host=node.config.host,
        port=node.config.port,
    )

async def main() -> None:
    project_root = Path(__file__).resolve().parents[1]
    setup_logging("e2_9", "INFO", project_root / "logs")

    random.seed(SEED)

    nodes = []
    for i in range(NODES):
        cfg = NodeConfig(
            node_id=f"node{i}", host="127.0.0.1", port=BASE_PORT + i,
            state_dir=str(project_root / "data" / "state" / f"e2_9_node{i}"),
            protocol_version=1, max_frame_payload=1048576,
            connection_timeout=3.0, rpc_timeout=3.0,
        )
        nodes.append(Node(cfg))

    for node in nodes:
        await node.start()
    print(f"\nЗапущено {NODES} узлов.")

    seed_node = nodes[0]
    for i in range(1, NODES):
        ok = await nodes[i].ping(seed_node.config.host, seed_node.config.port)
        if not ok:
            print(f"Внимание: node{i} не смог пингануть seed")
            continue
        await nodes[i].add_contact(make_contact(seed_node))
    for iteration in range(2):
        for i in range(1, NODES):
            target = nodes[i].identity.node_id
            bootstrap = nodes[i].routing.all_contacts()
            if not bootstrap:
                bootstrap = [make_contact(seed_node)]
            lookup = IterativeLookup(nodes[i], target)
            found = await lookup.run(bootstrap)
            for c in found:
                if c.node_id != nodes[i].identity.node_id:
                    await nodes[i].add_contact(c)

    print("\nBootstrap завершён. Таблицы наполнены.")

    results = []
    for i in range(LOOKUPS):
        initiator_idx = random.randint(0, NODES - 1)
        target_idx = random.randint(0, NODES - 1)
        while target_idx == initiator_idx:
            target_idx = random.randint(0, NODES - 1)

        initiator = nodes[initiator_idx]
        target_node = nodes[target_idx]
        target_id = target_node.identity.node_id
        bootstrap = initiator.routing.all_contacts()
        if not bootstrap:
            print(f"Lookup {i+1}: у node{initiator_idx} пустая таблица, пропуск")
            continue

        lookup = IterativeLookup(initiator, target_id)
        found = await lookup.run(bootstrap)
        found_ids = [c.node_id for c in found]
        target_found = target_id in found_ids

        results.append({
            "lookup_id": i + 1,
            "initiator": f"node{initiator_idx}",
            "target": f"node{target_idx}",
            "rpc_count": lookup.rpc_count,
            "iterations": lookup.iterations,
            "contacts_found": len(found),
            "target_found": target_found,
        })

        status = "OK" if target_found else "MISS"
        print(
            f"Lookup {i+1:2d}: node{initiator_idx} -> node{target_idx} "
            f"| RPC={lookup.rpc_count}, iter={lookup.iterations}, "
            f"found={len(found)}, target={status}"
        )
        
    out_dir = project_root / "data" / "check" / "E2-9"
    out_dir.mkdir(parents=True, exist_ok=True)

    csv_path = out_dir / "lookup_results.csv"
    with csv_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=[
            "lookup_id", "initiator", "target",
            "rpc_count", "iterations", "contacts_found", "target_found",
        ])
        writer.writeheader()
        writer.writerows(results)

    rpc_values = [r["rpc_count"] for r in results]
    iter_values = [r["iterations"] for r in results]
    found_values = [r["contacts_found"] for r in results]
    found_target = sum(1 for r in results if r["target_found"])

    summary = {
        "total_lookups": len(results),
        "targets_found": found_target,
        "target_found_pct": round(100 * found_target / len(results), 1),
        "rpc": {
            "min": min(rpc_values),
            "max": max(rpc_values),
            "mean": round(statistics.mean(rpc_values), 2),
            "median": statistics.median(rpc_values),
        },
        "iterations": {
            "min": min(iter_values),
            "max": max(iter_values),
            "mean": round(statistics.mean(iter_values), 2),
            "median": statistics.median(iter_values),
        },
        "contacts_found": {
            "min": min(found_values),
            "max": max(found_values),
            "mean": round(statistics.mean(found_values), 2),
            "median": statistics.median(found_values),
        },
    }

    summary_path = out_dir / "summary.json"
    summary_path.write_text(
        json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8"
    )

    print("\n=== Сводка ===")
    print(f"Всего lookup: {summary['total_lookups']}")
    print(f"Цель найдена: {summary['targets_found']} "
          f"({summary['target_found_pct']}%)")
    print(f"RPC: min={summary['rpc']['min']}, max={summary['rpc']['max']}, "
          f"mean={summary['rpc']['mean']}, median={summary['rpc']['median']}")
    print(f"Итераций: min={summary['iterations']['min']}, "
          f"max={summary['iterations']['max']}, "
          f"mean={summary['iterations']['mean']}")
    print(f"Контактов: min={summary['contacts_found']['min']}, "
          f"max={summary['contacts_found']['max']}, "
          f"mean={summary['contacts_found']['mean']}")

    print(f"\nРезультаты: {csv_path}")
    print(f"Сводка: {summary_path}")

    for node in nodes:
        await node.stop()
    print("\nГотово.")


if __name__ == "__main__":
    asyncio.run(main())
