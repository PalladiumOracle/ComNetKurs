from __future__ import annotations
import asyncio
import time
from pathlib import Path
import pytest
from p2p.config import NodeConfig
from p2p.dht.record import create_signed_record
from p2p.node.node import Node

@pytest.fixture
async def two_nodes(tmp_path: Path):
    cfg1 = NodeConfig(
        node_id="node1", host="127.0.0.1", port=6001,
        state_dir=str(tmp_path / "state1"),
        protocol_version=1, max_frame_payload=1048576,
        connection_timeout=2.0, rpc_timeout=2.0,
    )
    cfg2 = NodeConfig(
        node_id="node2", host="127.0.0.1", port=6002,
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
async def test_expired_record_not_returned(two_nodes, monkeypatch) -> None:
    node1, node2, cfg1, cfg2 = two_nodes
    record = create_signed_record(
        node1.identity, host="127.0.0.1", port=6001,
        sequence_number=1, ttl_seconds=3,
    )
    ok = await node1.store_record(cfg2.host, cfg2.port, record)
    assert ok is True
    result = await node1.find_value(cfg2.host, cfg2.port, record.owner_id)
    assert result["status"] == "found"
    await asyncio.sleep(4.0)
    result = await node1.find_value(cfg2.host, cfg2.port, record.owner_id)
    assert result["status"] != "found", (
        "Истёкшая запись всё ещё возвращается"
    )

@pytest.mark.asyncio
async def test_rollback_rejected(two_nodes) -> None:
    node1, node2, cfg1, cfg2 = two_nodes
    old_record = create_signed_record(
        node1.identity, host="127.0.0.1", port=6001, sequence_number=5,
    )
    ok = await node1.store_record(cfg2.host, cfg2.port, old_record)
    assert ok is True
    rollback = create_signed_record(
        node1.identity, host="127.0.0.1", port=6001, sequence_number=3,
    )
    ok2 = await node1.store_record(cfg2.host, cfg2.port, rollback)
    assert ok2 is False, "Откат (seq=3 после seq=5) должен быть отклонён"
    result = await node1.find_value(cfg2.host, cfg2.port, old_record.owner_id)
    assert result["status"] == "found"
    assert result["record"]["sequence_number"] == 5

@pytest.mark.asyncio
async def test_store_higher_sequence_accepted(two_nodes) -> None:
    node1, node2, cfg1, cfg2 = two_nodes
    old_record = create_signed_record(
        node1.identity, host="127.0.0.1", port=6001, sequence_number=5,
    )
    ok = await node1.store_record(cfg2.host, cfg2.port, old_record)
    assert ok is True
    new_record = create_signed_record(
        node1.identity, host="127.0.0.1", port=6001, sequence_number=6,
    )
    ok2 = await node1.store_record(cfg2.host, cfg2.port, new_record)
    assert ok2 is True
    result = await node1.find_value(cfg2.host, cfg2.port, old_record.owner_id)
    assert result["status"] == "found"
    assert result["record"]["sequence_number"] == 6
