from __future__ import annotations
import hashlib
from pathlib import Path
import pytest
from p2p.config import NodeConfig
from p2p.dht.lookup import IterativeLookup
from p2p.dht.routing import Contact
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
    for i in range(3):
        cfg = NodeConfig(
            node_id=f"node{i}", host="127.0.0.1", port=5201 + i,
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
async def test_multihop_lookup(three_nodes) -> None:
    node_a, node_b, node_c = three_nodes
    contact_b = Contact(
        node_id=node_b.identity.node_id,
        public_key=node_b.identity.public_key_bytes,
        host="127.0.0.1", port=5202,
    )
    await node_a.add_contact(contact_b)
    
    contact_c = Contact(
        node_id=node_c.identity.node_id,
        public_key=node_c.identity.public_key_bytes,
        host="127.0.0.1", port=5203,
    )
    await node_b.add_contact(contact_c)
    
    a_contacts = node_a.routing.all_contacts()
    a_contact_ids = [c.node_id for c in a_contacts]
    assert node_c.identity.node_id not in a_contact_ids
    target = node_c.identity.node_id
    lookup = IterativeLookup(
        node_a, target,
        alpha=node_a.config.alpha,
        k=node_a.config.lookup_k,
    )

    bootstrap = [contact_b]  
    found = await lookup.run(bootstrap)
    
    found_ids = [c.node_id for c in found]
    assert target in found_ids, (
        f"Цель не найдена. found={[c.node_id_hex[:8] for c in found]}"
    )
    
    assert lookup.rpc_count > 1, (
        f"RPC={lookup.rpc_count}, ожидалось > 1"
    )
    
    assert lookup.iterations > 1, (
        f"Итераций={lookup.iterations}, ожидалось > 1"
    )
