from __future__ import annotations
import asyncio
import json
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from p2p.config import NodeConfig
from p2p.dht.record import create_signed_record
from p2p.dht.routing import Contact
from p2p.logging_setup import setup_logging
from p2p.node.node import Node

async def main() -> None:
    project_root = Path(__file__).resolve().parents[1]
    setup_logging("e3_4", "INFO", project_root / "logs")

    nodes = []
    for i in range(4):
        cfg = NodeConfig(
            node_id=f"node{i}", host="127.0.0.1", port=6300 + i,
            state_dir=str(project_root / "data" / "state" / f"e3_4_node{i}"),
            protocol_version=1, max_frame_payload=1048576,
            connection_timeout=3.0, rpc_timeout=3.0,
        )
        nodes.append(Node(cfg))

    for node in nodes:
        await node.start()

    initiator = nodes[0]
    for i in range(1, 4):
        await initiator.add_contact(Contact(
            node_id=nodes[i].identity.node_id,
            public_key=nodes[i].identity.public_key_bytes,
            host="127.0.0.1", port=6300 + i,
        ))

    record = create_signed_record(
        initiator.identity, host="127.0.0.1", port=6300, sequence_number=1,
    )
    print(f"\nЗапись: {record.owner_id.hex()[:8]}...")

    ok = await initiator.store_replicated(record, r=3)
    print(f"Репликация: {ok}/3 подтверждений")
    out_dir = project_root / "data" / "check" / "E3-4"
    out_dir.mkdir(parents=True, exist_ok=True)

    for i in range(1, 4):
        storage = nodes[i].storage
        data = {
            "node_id": f"node{i}",
            "records_count": len(storage),
            "records": [oid.hex() for oid in storage.keys()],
        }
        (out_dir / f"node{i}_storage.json").write_text(
            json.dumps(data, indent=2), encoding="utf-8",
        )
        print(f"node{i}: {len(storage)} записей в хранилище")

    for node in nodes:
        await node.stop()
    print(f"\nГотово. Логи в {out_dir}")


if __name__ == "__main__":
    asyncio.run(main())
