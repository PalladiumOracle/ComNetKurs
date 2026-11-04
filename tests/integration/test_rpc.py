from __future__ import annotations
import asyncio
import hashlib
from pathlib import Path
import pytest
from p2p.config import NodeConfig
from p2p.dht.routing import Contact
from p2p.dht.xor import xor_distance
from p2p.node.node import Node

def make_contact(pubkey: bytes, host: str, port: int) -> Contact:
    return Contact(
        node_id=hashlib.sha256(pubkey).digest(),
        public_key=pubkey,
        host=host, port=port,
    )

@pytest.fixture
async def three_nodes(tmp_path: Path):
    nodes = []
    configs = []
    for i in range(3):
        cfg = NodeConfig(
            node_id=f"node{i}", host="127.0.0.1", port=5200 + i,
            state_dir=str(tmp_path / f"state{i}"),
            protocol_version=1, max_frame_payload=1048576,
            connection_timeout=2.0, rpc_timeout=2.0,
        )
        configs.append(cfg)
        nodes.append(Node(cfg))
    
    for node in nodes:
        await node.start()
    
    yield nodes, configs
    
    for node in nodes:
        await node.stop()

@pytest.mark.asyncio
async def test_ping_pong_correlation(three_nodes) -> None:
    nodes, _ = three_nodes
    node0, node1 = nodes[0], nodes[1]
    ok = await node0.ping("127.0.0.1", 5201)
    assert ok is True

@pytest.mark.asyncio
async def test_find_node_respects_limit(three_nodes) -> None:
    nodes, _ = three_nodes
    node0, node1 = nodes[0], nodes[1]
    for i in range(5):
        dummy_pub = bytes([i]) * 32
        contact = make_contact(dummy_pub, "127.0.0.1", 5300 + i)
        await node1.add_contact(contact)
    contacts = await node0.find_node("127.0.0.1", 5201, target_id=node0.identity.node_id, limit=2)
    assert len(contacts) <= 2

@pytest.mark.asyncio
async def test_find_node_xor_order(three_nodes) -> None:
    nodes, _ = three_nodes
    node0, node1 = nodes[0], nodes[1]
    node1.routing.buckets.clear()
    target = node0.identity.node_id
    
    p1 = b"\x00" * 32
    p2 = b"\x01" + b"\x00" * 31
    p3 = b"\xff" + b"\x00" * 31
    
    c1 = make_contact(p1, "127.0.0.1", 5301)
    c2 = make_contact(p2, "127.0.0.1", 5302)
    c3 = make_contact(p3, "127.0.0.1", 5303)
    
    await node1.add_contact(c1)
    await node1.add_contact(c2)
    await node1.add_contact(c3)
    
    contacts = await node0.find_node("127.0.0.1", 5201, target_id=target, limit=3)
    ids = [bytes.fromhex(c["node_id"]) for c in contacts]
    distances = [xor_distance(target, nid) for nid in ids]
    assert distances == sorted(distances)
