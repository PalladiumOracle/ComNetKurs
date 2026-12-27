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
async def five_nodes(tmp_path: Path):
    nodes = []
    for i in range(5):
        cfg = NodeConfig(
            node_id=f"node{i}", host="127.0.0.1", port=5400 + i,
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
async def test_bootstrap_survives_seed_failure(five_nodes) -> None:
    nodes = five_nodes
    seed = nodes[0]
    for i in range(1, 5):
        ok = await nodes[i].ping("127.0.0.1", 5400)
        assert ok is True, f"node{i} не смог пингануть seed"
        target = nodes[i].identity.node_id
        bootstrap = [Contact(
            node_id=seed.identity.node_id,
            public_key=seed.identity.public_key_bytes,
            host="127.0.0.1", port=5400,
        )]
        lookup = IterativeLookup(
            nodes[i], target,
            alpha=nodes[i].config.alpha,
            k=nodes[i].config.lookup_k,
        )

        found = await lookup.run(bootstrap)
        for c in found:
            if c.node_id != nodes[i].identity.node_id:
                await nodes[i].add_contact(c)
    for i in range(1, 5):
        target = nodes[i].identity.node_id
        bootstrap = nodes[i].routing.all_contacts()
        if not bootstrap:
            continue
        lookup = IterativeLookup(
            nodes[i], target,
            alpha=nodes[i].config.alpha,
            k=nodes[i].config.lookup_k,
        )
        found = await lookup.run(bootstrap)
        for c in found:
            if c.node_id != nodes[i].identity.node_id:
                await nodes[i].add_contact(c)
    for i in range(1, 5):
        contacts = nodes[i].routing.all_contacts()
        assert len(contacts) > 1, f"node{i} вырожден: {len(contacts)} контактов"
    target = nodes[4].identity.node_id
    bootstrap = nodes[1].routing.all_contacts()
    lookup_before = IterativeLookup(
        nodes[1], target,
        alpha=nodes[1].config.alpha,
        k=nodes[1].config.lookup_k,
    )

    found_before = await lookup_before.run(bootstrap)
    assert len(found_before) > 0
    assert target in [c.node_id for c in found_before]
    await seed.stop()
    bootstrap_after = [
        c for c in nodes[1].routing.all_contacts()
        if c.node_id != seed.identity.node_id
    ]
    lookup_after = IterativeLookup(
        nodes[1], target,
        alpha=nodes[1].config.alpha,
        k=nodes[1].config.lookup_k,
    )

    found_after = await lookup_after.run(bootstrap_after)
    assert len(found_after) > 0, "lookup после остановки seed не сработал"
    assert target in [c.node_id for c in found_after], (
        f"node1 не нашёл node4 после остановки seed. "
        f"found={[c.node_id_hex[:8] for c in found_after]}"
    )
    assert lookup_after.rpc_count > 0, "RPC после остановки seed = 0"
