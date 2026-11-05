from __future__ import annotations
import asyncio
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from p2p.config import NodeConfig
from p2p.dht.record import create_signed_record
from p2p.logging_setup import setup_logging
from p2p.node.node import Node

async def main() -> None:
    project_root = Path(__file__).resolve().parents[1]
    setup_logging("e3_7", "INFO", project_root / "logs")

    cfg = NodeConfig(
        node_id="node0", host="127.0.0.1", port=6400,
        state_dir=str(project_root / "data" / "state" / "e3_7_node0"),
        protocol_version=1, max_frame_payload=1048576,
        connection_timeout=3.0, rpc_timeout=3.0,
    )
    node = Node(cfg)
    await node.start()
    record = create_signed_record(
        node.identity, host="127.0.0.1", port=6400,
        sequence_number=1, ttl_seconds=3,
    )
    node.storage[record.owner_id] = record
    print(f"Запись {record.owner_id.hex()[:8]}... добавлена (TTL=3s)")
    print(f"Записей в хранилище: {len(node.storage)}")
    await node.start_maintenance()
    print("Обслуживание запущено.")
    print("Ждём 8 секунд...")
    await asyncio.sleep(8.0)
    print(f"Записей в хранилище после очистки: {len(node.storage)}")
    assert len(node.storage) == 0, "Истёкшая запись не удалена!"
    await node.stop()
    print("\nГотово. Логи в logs/e3_7.log")


if __name__ == "__main__":
    asyncio.run(main())
