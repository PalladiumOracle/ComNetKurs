from __future__ import annotations
import asyncio
from pathlib import Path
import pytest
from p2p.config import NodeConfig
from p2p.dht.record import create_signed_record
from p2p.dht.routing import Contact
from p2p.node.node import Node

@pytest.fixture
async def four_nodes(tmp_path: Path):
    nodes = []
    for i in range(4):
        cfg = NodeConfig(
            node_id=f"node{i}", host="127.0.0.1", port=5900 + i,
            state_dir=str(tmp_path / f"state{i}"),
            protocol_version=1, max_frame_payload=1048576,
            connection_timeout=2.0, rpc_timeout=2.0,
        )
        nodes.append(Node(cfg))
    for node in nodes:
        await node.start()
    yield nodes
    for node in nodes:
        try:
            await node.stop()
        except Exception:
            pass

@pytest.mark.asyncio
async def test_find_value_after_holder_failure(four_nodes) -> None:
    nodes = four_nodes
    initiator = nodes[0]
    for i in range(1, 4):
        contact = Contact(
            node_id=nodes[i].identity.node_id,
            public_key=nodes[i].identity.public_key_bytes,
            host="127.0.0.1", port=5900 + i,
        )
        await initiator.add_contact(contact)
        contact_init = Contact(
            node_id=initiator.identity.node_id,
            public_key=initiator.identity.public_key_bytes,
            host="127.0.0.1", port=5900,
        )
        await nodes[i].add_contact(contact_init)

    record = create_signed_record(
        initiator.identity, host="127.0.0.1", port=5900, sequence_number=1,
    )
    ok_count = await initiator.store_replicated(record, r=3)
    assert ok_count >= 2, f"Ожидалось >=2, получено {ok_count}"

    found = await initiator.find_value_replicated(record.owner_id, r=3)
    assert found is not None, "Запись не найдена до отказа"
    assert found["owner_id"] == record.owner_id.hex()

    await nodes[2].stop()
    print("\nnode2 (хранитель) остановлен.")

    found_after = await initiator.find_value_replicated(record.owner_id, r=3)
    assert found_after is not None, (
        "Запись не найдена после отказа хранителя"
    )
    assert found_after["owner_id"] == record.owner_id.hex()
    print("Запись найдена через DHT после отказа хранителя.")
