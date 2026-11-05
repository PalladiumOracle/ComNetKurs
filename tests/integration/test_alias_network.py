from __future__ import annotations
import asyncio
from pathlib import Path
import pytest
from p2p.config import NodeConfig
from p2p.dht.alias import create_signed_alias
from p2p.node.node import Node

@pytest.fixture
async def four_nodes(tmp_path: Path):
    names = ["john", "paul", "george", "ringo"]
    nodes = []
    for i, name in enumerate(names):
        cfg = NodeConfig(
            node_id=f"{name}_node", host="127.0.0.1", port=6201 + i,
            state_dir=str(tmp_path / f"s_{name}"),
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
async def test_alias_store_and_find(four_nodes) -> None:
    node_john, node_paul, _, _ = four_nodes
    alias = create_signed_alias(node_john.identity, "John")
    ok = await node_john.store_alias("127.0.0.1", 6202, alias)
    assert ok is True
    found = await node_paul.find_alias("127.0.0.1", 6202, "john")
    assert found is not None
    assert found["alias"] == "john"
    assert found["owner_id"] == node_john.identity.node_id_hex

@pytest.mark.asyncio
async def test_alias_conflict_rejected(four_nodes) -> None:
    node_john, node_paul, _, _ = four_nodes
    john_alias = create_signed_alias(node_john.identity, "John")
    ok = await node_john.store_alias("127.0.0.1", 6202, john_alias)
    assert ok is True
    paul_alias = create_signed_alias(node_paul.identity, "John")
    ok2 = await node_paul.store_alias("127.0.0.1", 6202, paul_alias)
    assert ok2 is False
    found = await node_paul.find_alias("127.0.0.1", 6202, "john")
    assert found is not None
    assert found["owner_id"] == node_john.identity.node_id_hex

@pytest.mark.asyncio
async def test_beatles(four_nodes) -> None:
    node_john, node_paul, node_george, node_ringo = four_nodes
    john_alias = create_signed_alias(node_john.identity, "John")
    paul_alias = create_signed_alias(node_paul.identity, "Paul")
    george_alias = create_signed_alias(node_george.identity, "George")
    ringo_alias = create_signed_alias(node_ringo.identity, "Ringo")

    target_host, target_port = "127.0.0.1", 6203
    assert await node_john.store_alias(target_host, target_port, john_alias) is True
    assert await node_paul.store_alias(target_host, target_port, paul_alias) is True
    assert await node_george.store_alias(target_host, target_port, george_alias) is True
    assert await node_ringo.store_alias(target_host, target_port, ringo_alias) is True

    found_john = await node_george.find_alias(target_host, target_port, "john")
    found_paul = await node_george.find_alias(target_host, target_port, "paul")
    found_george = await node_george.find_alias(target_host, target_port, "george")
    found_ringo = await node_george.find_alias(target_host, target_port, "ringo")

    assert found_john is not None
    assert found_paul is not None
    assert found_george is not None
    assert found_ringo is not None

    owners = {found_john["owner_id"], found_paul["owner_id"],
              found_george["owner_id"], found_ringo["owner_id"]}
    assert len(owners) == 4
