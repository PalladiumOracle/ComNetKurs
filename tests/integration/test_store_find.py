from __future__ import annotations
import asyncio
from pathlib import Path
import pytest
from p2p.config import NodeConfig
from p2p.dht.record import create_signed_record
from p2p.node.node import Node

@pytest.fixture
async def two_nodes(tmp_path: Path):
    cfg1 = NodeConfig(
        node_id="node1", host="127.0.0.1", port=5701,
        state_dir=str(tmp_path / "state1"),
        protocol_version=1, max_frame_payload=1048576,
        connection_timeout=2.0, rpc_timeout=2.0,
    )
    cfg2 = NodeConfig(
        node_id="node2", host="127.0.0.1", port=5702,
        state_dir=str(tmp_path / "state2"),
        protocol_version=1, max_frame_payload=1048576,
        connection_timeout=2.0, rpc_timeout=2.0,
    )
    node1 = Node(cfg1)
    node2 = Node(cfg2)
    await node1.start()
    await node2.start()
    yield node1, node2, cfg1, cfg2
    await node1.stop()
    await node2.stop()

@pytest.mark.asyncio
async def test_store_then_find(two_nodes) -> None:
    node1, node2, cfg1, cfg2 = two_nodes
    record = create_signed_record(
        node1.identity, host="127.0.0.1", port=5701, sequence_number=1,
    )
    ok = await node1.store_record(cfg2.host, cfg2.port, record)
    assert ok is True
    result = await node1.find_value(cfg2.host, cfg2.port, record.owner_id)
    assert result["status"] == "found"
    assert result["record"]["owner_id"] == record.owner_id.hex()

@pytest.mark.asyncio
async def test_find_value_not_found(two_nodes) -> None:
    node1, node2, cfg1, cfg2 = two_nodes
    fake_id = b"\xaa" * 32
    result = await node1.find_value(cfg2.host, cfg2.port, fake_id)
    assert result["status"] == "not_found"
    assert "contacts" in result

@pytest.mark.asyncio
async def test_store_rejects_invalid_record(two_nodes) -> None:
    node1, node2, cfg1, cfg2 = two_nodes
    record = create_signed_record(
        node1.identity, host="127.0.0.1", port=5701, sequence_number=1,
    )
    bad_sig = bytes([record.signature[0] ^ 0xFF]) + record.signature[1:]
    bad_record = type(record)(data=record.data, signature=bad_sig)
    ok = await node1.store_record(cfg2.host, cfg2.port, bad_record)
    assert ok is False
