from __future__ import annotations
import asyncio
from pathlib import Path
import pytest
from p2p.config import NodeConfig
from p2p.dht.record import create_signed_record
from p2p.node.node import Node
from p2p.dht.routing import Contact

@pytest.fixture
async def four_nodes(tmp_path: Path):
    nodes = []
    for i in range(4):
        cfg = NodeConfig(
            node_id=f"node{i}", host="127.0.0.1", port=5800 + i,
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
async def test_replication_to_three_holders(four_nodes) -> None:
    nodes = four_nodes
    initiator = nodes[0]
    for i in range(1, 4):
        await initiator.add_contact(Contact(
            node_id=nodes[i].identity.node_id,
            public_key=nodes[i].identity.public_key_bytes,
            host="127.0.0.1", port=5800 + i,
        ))

    record = create_signed_record(
        initiator.identity, host="127.0.0.1", port=5800, sequence_number=1,
    )
    ok_count = await initiator.store_replicated(record, r=3)
    assert ok_count >= 2
    for i in range(1, 4):
        result = await initiator.find_value("127.0.0.1", 5800 + i, record.owner_id)
        if result["status"] == "found":
            assert result["record"]["owner_id"] == record.owner_id.hex()

    found_count = 0
    for i in range(1, 4):
        result = await initiator.find_value("127.0.0.1", 5800 + i, record.owner_id)
        if result["status"] == "found":
            found_count += 1
    assert found_count >= 2
