from __future__ import annotations
import hashlib
import os
from pathlib import Path
import pytest
from p2p.config import NodeConfig
from p2p.dht.routing import Contact
from p2p.filetransfer import FileChunker, FileTransferError
from p2p.netem import NetEm, NetEmProfile
from p2p.node.node import Node
from p2p.tunnel.route import Hop

BASE_PORT = 7101
NAMES = ["sender", "relay", "dest"]


def make_nodes(tmp_path: Path, base_port: int, names=NAMES) -> list[Node]:
    nodes = []
    for i, name in enumerate(names):
        cfg = NodeConfig(
            node_id=name, host="127.0.0.1", port=base_port + i,
            state_dir=str(tmp_path / f"ft_{name}_{base_port}"),
            protocol_version=1, max_frame_payload=1048576,
            connection_timeout=8.0, rpc_timeout=8.0,
        )
        nodes.append(Node(cfg))
    return nodes


def contact_of(node: Node) -> Contact:
    return Contact(
        node_id=node.identity.node_id,
        public_key=node.identity.public_key_bytes,
        host=node.config.host,
        port=node.config.port,
    )


def hop_of(node: Node) -> Hop:
    return Hop(
        node_id=node.identity.node_id,
        host=node.config.host,
        port=node.config.port,
    )


@pytest.fixture
async def pair(tmp_path: Path):
    nodes = make_nodes(tmp_path, BASE_PORT, names=["sender", "dest"])
    for n in nodes:
        await n.start()
    a, b = nodes
    await a.add_contact(contact_of(b))
    await b.add_contact(contact_of(a))
    yield a, b
    for n in nodes:
        await n.stop()


@pytest.mark.asyncio
async def test_file_transfer_integrity_and_dedup(pair) -> None:
    sender, dest = pair
    block = os.urandom(1024)
    data = block + os.urandom(1024) + block + block + block
    name = "dedup-test.bin"

    stats = await sender.send_file(
        hop_of(dest), data, name, block_size=1024, timeout=8.0,
    )
    assert stats["sent_blocks"] == 5
    assert stats["retries"] == 0
    assert stats["file_id"] == hashlib.sha256(data).hexdigest()
    received = dest.received_files.get(bytes.fromhex(stats["file_id"]))
    assert received == data
    assert hashlib.sha256(received).hexdigest() == stats["file_id"]


@pytest.mark.asyncio
async def test_file_transfer_under_netem_loss(pair) -> None:
    sender, dest = pair
    data = os.urandom(4096)
    netem = NetEm(NetEmProfile(loss_pct=40.0, seed=99))

    stats = await sender.send_file(
        hop_of(dest), data, "lossy.bin", block_size=1024,
        netem=netem, timeout=8.0,
    )
    assert stats["sent_blocks"] == 4
    assert stats["retries"] > 0
    assert netem.stats.dropped > 0
    received = dest.received_files.get(bytes.fromhex(stats["file_id"]))
    assert received == data


@pytest.mark.asyncio
async def test_file_transfer_under_netem_delay(pair) -> None:
    sender, dest = pair
    data = os.urandom(2048)
    netem = NetEm(NetEmProfile(delay_ms=20.0, seed=3))

    stats = await sender.send_file(
        hop_of(dest), data, "slow.bin", block_size=1024,
        netem=netem, timeout=8.0,
    )
    assert stats["sent_blocks"] == 2
    assert stats["duration_sec"] >= 0.03  
    received = dest.received_files.get(bytes.fromhex(stats["file_id"]))
    assert received == data


@pytest.mark.asyncio
async def test_file_transfer_corrupted_block_rejected(pair) -> None:
    sender, dest = pair
    from p2p.filetransfer import FileAssembler, make_manifest_payload

    data = os.urandom(2048)
    chunker = FileChunker(block_size=1024)
    manifest = chunker.build_manifest("corrupt.bin", data)
    resp = dest.file_transfer.on_chunk(make_manifest_payload(manifest))
    assert resp["status"] == "ok"
    bad_payload = {
        "file_id": manifest.file_id,
        "name": manifest.name,
        "index": 0,
        "size": manifest.size,
        "block_size": manifest.block_size,
        "total_blocks": 2,
        "block_sha256": manifest.blocks[0].sha256,
        "data_b64": __import__("base64").b64encode(os.urandom(1024)).decode(),
    }
    resp = dest.file_transfer.on_chunk(bad_payload)
    assert resp["status"] == "rejected"


@pytest.mark.asyncio
async def test_file_retransfer_after_reject(tmp_path: Path) -> None:
    nodes = make_nodes(tmp_path, BASE_PORT + 50, names=["s2", "d2"])
    for n in nodes:
        await n.start()
    sender, dest = nodes
    await sender.add_contact(contact_of(dest))
    await dest.add_contact(contact_of(sender))

    from p2p.filetransfer import make_chunk_frame_payload, make_manifest_payload

    data = os.urandom(3072)
    chunker = FileChunker(block_size=1024)
    manifest = chunker.build_manifest("retry.bin", data)

    dest.file_transfer.on_chunk(make_manifest_payload(manifest))
    blocks = list(chunker.iter_blocks(data))
    bad = {
        "file_id": manifest.file_id, "index": 0,
        "data_b64": __import__("base64").b64encode(b"\x00" * 1024).decode(),
    }
    assert dest.file_transfer.on_chunk(bad)["status"] == "rejected"
    good0 = make_chunk_frame_payload(manifest, 0, blocks[0][1])
    assert dest.file_transfer.on_chunk(good0)["status"] == "ok"

    good1 = make_chunk_frame_payload(manifest, 1, blocks[1][1])
    assert dest.file_transfer.on_chunk(good1)["status"] == "ok"
    assert dest.file_transfer.on_chunk(good1)["status"] == "duplicate"

    good2 = make_chunk_frame_payload(manifest, 2, blocks[2][1])
    resp = dest.file_transfer.on_chunk(good2)
    assert resp["status"] == "complete"

    received = dest.received_files.get(bytes.fromhex(manifest.file_id))
    assert received == data

    for n in nodes:
        await n.stop()
