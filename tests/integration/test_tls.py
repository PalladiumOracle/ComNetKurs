from __future__ import annotations
import asyncio
import ssl
from pathlib import Path
import pytest
from p2p.config import NodeConfig
from p2p.node.node import Node

@pytest.fixture
async def two_nodes(tmp_path: Path):
    cfg1 = NodeConfig(
        node_id="node1", host="127.0.0.1", port=6501,
        state_dir=str(tmp_path / "s1"), protocol_version=1,
        max_frame_payload=1048576, connection_timeout=2.0, rpc_timeout=2.0,
        k_bucket_size=8, alpha=3, lookup_k=8, 
    )
    cfg2 = NodeConfig(
        node_id="node2", host="127.0.0.1", port=6502,
        state_dir=str(tmp_path / "s2"), protocol_version=1,
        max_frame_payload=1048576, connection_timeout=2.0, rpc_timeout=2.0,
        k_bucket_size=8, alpha=3, lookup_k=8, 
    )
    n1 = Node(cfg1)
    n2 = Node(cfg2)
    await n1.start()
    await n2.start()
    yield n1, n2, cfg1, cfg2
    await n1.stop()
    await n2.stop()


@pytest.mark.asyncio
async def test_tls_ping(two_nodes) -> None:
    n1, n2, cfg1, cfg2 = two_nodes
    ok = await n1.ping(cfg2.host, cfg2.port)
    assert ok is True

@pytest.mark.asyncio
async def test_tls_wrong_node_id(two_nodes) -> None:
    n1, n2, cfg1, cfg2 = two_nodes
    from p2p.protocol.frame import FRAME_TYPE_PING, Frame, FrameHeader, PROTOCOL_VERSION
    from p2p.transport.connection import connect_and_send
    import json

    rid = 1
    payload = json.dumps({"type": "PING", "sender": n1._make_sender_info()}).encode()
    frame = Frame(
        header=FrameHeader(PROTOCOL_VERSION, FRAME_TYPE_PING, 0, rid, len(payload)),
        payload=payload,
    )
    resp = await connect_and_send(
        cfg2.host, cfg2.port, frame,
        max_frame_payload=cfg2.max_frame_payload,
        connection_timeout=2.0,
        expected_request_id=rid,
        tls_cert=n1.cert_path,
        tls_key=n1.key_path,
        expected_node_id="deadbeef" * 8,  
    )
    assert resp is None  
