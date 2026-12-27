from __future__ import annotations
import hashlib
import os
from pathlib import Path
import pytest
from p2p.config import NodeConfig
from p2p.dht.routing import Contact
from p2p.node.node import Node

def make_contact(pubkey: bytes, host: str, port: int) -> Contact:
    return Contact(
        node_id=hashlib.sha256(pubkey).digest(),
        public_key=pubkey,
        host=host, port=port,
    )

def make_contact_from_node(node: "Node") -> Contact:
    return Contact(
        node_id=node.identity.node_id,
        public_key=node.identity.public_key_bytes,
        host=node.config.host,
        port=node.config.port,
    )


@pytest.mark.asyncio
async def test_lru_alive_is_kept(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr("p2p.dht.routing.bucket_index", lambda local, remote: 0)
    
    cfg = NodeConfig(
        node_id="host", host="127.0.0.1", port=5301,
        state_dir=str(tmp_path / "host"),
        protocol_version=1, max_frame_payload=1024,
        connection_timeout=2.0, rpc_timeout=2.0,
    )
    host = Node(cfg)
    await host.start()

    cfg2 = NodeConfig(
        node_id="neighbor", host="127.0.0.1", port=5302,
        state_dir=str(tmp_path / "neighbor"),
        protocol_version=1, max_frame_payload=1024,
        connection_timeout=2.0, rpc_timeout=2.0,
    )
    neighbor = Node(cfg2)
    await neighbor.start()

    host.routing.k = 1
    host.routing.buckets.clear()

    contact_neighbor = make_contact(neighbor.identity.public_key_bytes,
                                    cfg2.host, cfg2.port)
    status = await host.add_contact(contact_neighbor)
    assert status == "added"

    dummy_pub = b"\x01" * 32
    contact_dummy = make_contact(dummy_pub, "127.0.0.1", 5399)
    status2 = await host.add_contact(contact_dummy)
    
    assert status2 == "rejected"

    await host.stop()
    await neighbor.stop()

@pytest.mark.asyncio
async def test_lru_dead_is_replaced(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr("p2p.dht.routing.bucket_index", lambda local, remote: 0)
    monkeypatch.setattr("p2p.node.node.bucket_index", lambda local, remote: 0)
    
    cfg = NodeConfig(
        node_id="host", host="127.0.0.1", port=5311,
        state_dir=str(tmp_path / "host"),
        protocol_version=1, max_frame_payload=1024,
        connection_timeout=1.0, rpc_timeout=1.0,
    )
    host = Node(cfg)
    await host.start()

    cfg2 = NodeConfig(
        node_id="dead", host="127.0.0.1", port=5312,
        state_dir=str(tmp_path / "dead"),
        protocol_version=1, max_frame_payload=1024,
        connection_timeout=1.0, rpc_timeout=1.0,
    )
    dead = Node(cfg2)
    await dead.start()
    dead_pub = dead.identity.public_key_bytes
    await dead.stop()

    host.routing.k = 1
    host.routing.buckets.clear()

    contact_dead = make_contact(dead_pub, cfg2.host, cfg2.port)
    status = await host.add_contact(contact_dead)
    assert status == "added"

    new_pub = b"\x02" * 32
    contact_new = make_contact(new_pub, "127.0.0.1", 5398)
    status2 = await host.add_contact(contact_new)
    assert status2 == "replaced"

    all_contacts = host.routing.all_contacts()
    assert any(c.node_id == contact_new.node_id for c in all_contacts), (
        "contact_new не найден в таблице"
    )

    await host.stop()
