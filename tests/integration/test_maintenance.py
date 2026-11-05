from __future__ import annotations
import asyncio
from pathlib import Path
import pytest
from p2p.config import NodeConfig
from p2p.dht.record import create_signed_record
from p2p.dht.routing import Contact
from p2p.node.node import Node

@pytest.fixture
async def three_nodes(tmp_path: Path):
    nodes = []
    for i in range(3):
        cfg = NodeConfig(
            node_id=f"node{i}", host="127.0.0.1", port=6100 + i,
            state_dir=str(tmp_path / f"state{i}"),
            protocol_version=1, max_frame_payload=1048576,
            connection_timeout=2.0, rpc_timeout=2.0,
        )
        nodes.append(Node(cfg))
    for node in nodes:
        await node.start()
    yield nodes
    for node in nodes:
        await node.stop()

@pytest.mark.asyncio
async def test_ttl_cleanup(three_nodes) -> None:
    node0 = three_nodes[0]
    record = create_signed_record(
        node0.identity, host="127.0.0.1", port=6100,
        sequence_number=1, ttl_seconds=2,
    )
    node0.storage[record.owner_id] = record
    assert len(node0.storage) == 1
    await node0.start_maintenance()
    await asyncio.sleep(6.5)
    assert len(node0.storage) == 0, "Истёкшая запись не удалена"
    await node0.stop_maintenance()

@pytest.mark.asyncio
async def test_republish(three_nodes) -> None:
    nodes = three_nodes
    node0 = nodes[0]
    for i in range(1, 3):
        await node0.add_contact(Contact(
            node_id=nodes[i].identity.node_id,
            public_key=nodes[i].identity.public_key_bytes,
            host="127.0.0.1", port=6100 + i,
        ))
    record = create_signed_record(
        node0.identity, host="127.0.0.1", port=6100, sequence_number=1,
    )
    node0._owned_records[record.owner_id] = record

    await node0.start_maintenance()
    await asyncio.sleep(6.0)  
    found = 0
    for i in range(1, 3):
        result = await node0.find_value("127.0.0.1", 6100 + i, record.owner_id)
        if result["status"] == "found":
            found += 1
    assert found >= 1, "Переопубликование не сработало"

    await node0.stop_maintenance()
