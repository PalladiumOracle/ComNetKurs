from __future__ import annotations
import asyncio
import json
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from p2p.config import NodeConfig
from p2p.dht.lookup import IterativeLookup
from p2p.dht.routing import Contact
from p2p.logging_setup import setup_logging
from p2p.node.node import Node

NODES = 5
BASE_PORT = 5500

def make_contact(node: Node) -> Contact:
    return Contact(
        node_id=node.identity.node_id,
        public_key=node.identity.public_key_bytes,
        host=node.config.host,
        port=node.config.port,
    )


async def main() -> None:
    project_root = Path(__file__).resolve().parents[1]
    setup_logging("ring", "INFO", project_root / "logs")
    nodes = []
    for i in range(NODES):
        cfg = NodeConfig(
            node_id=f"node{i}", host="127.0.0.1", port=BASE_PORT + i,
            state_dir=str(project_root / "data" / "state" / f"e2_ring_node{i}"),
            protocol_version=1, max_frame_payload=1048576,
            connection_timeout=3.0, rpc_timeout=3.0,
        )
        nodes.append(Node(cfg))

    for node in nodes:
        await node.start()
    print(f"\nЗапущено {NODES} узлов в кольцо.")
    for i in range(NODES):
        left = nodes[(i - 1) % NODES]
        right = nodes[(i + 1) % NODES]
        await nodes[i].ping(left.config.host, left.config.port)
        await nodes[i].ping(right.config.host, right.config.port)
        await nodes[i].add_contact(make_contact(left))
        await nodes[i].add_contact(make_contact(right))
        print(f"node{i} знает node{(i-1)%NODES} и node{(i+1)%NODES}")
    target = nodes[3].identity.node_id
    print(f"\nnode1 ищет node3 (target={target.hex()[:16]}...)")
    bootstrap = nodes[1].routing.all_contacts()
    lookup = IterativeLookup(nodes[1], target)
    found = await lookup.run(bootstrap)
    print(f"Найдено {len(found)} контактов. RPC={lookup.rpc_count}, итераций={lookup.iterations}")
    for c in found[:3]:
        print(f"  {c.node_id_hex[:16]}... @ {c.host}:{c.port}")
    out_dir = project_root / "data" / "check" / "E2-8"
    out_dir.mkdir(parents=True, exist_ok=True)
    for i, node in enumerate(nodes):
        contacts = node.routing.all_contacts()
        data = [
            {"node_id": c.node_id_hex, "host": c.host, "port": c.port}
            for c in contacts
        ]
        (out_dir / f"ring_node{i}_routing.json").write_text(
            json.dumps(data, indent=2), encoding="utf-8",
        )

    print("\n Проверка таблиц")
    for i, node in enumerate(nodes):
        contacts = node.routing.all_contacts()
        print(f"node{i}: {len(contacts)} контактов")

    for node in nodes:
        await node.stop()
    print("\nГотово. Таблицы в data/check/E2-8/")


if __name__ == "__main__":
    asyncio.run(main())
