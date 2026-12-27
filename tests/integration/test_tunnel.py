from __future__ import annotations
import asyncio
import struct
from pathlib import Path
import pytest
from p2p.config import NodeConfig
from p2p.dht.routing import Contact
from p2p.node.node import Node
from p2p.protocol.frame import FRAME_TYPE_TUNNEL_DATA
from p2p.tunnel.crypto import aead_encrypt, nonce_from_counter
from p2p.tunnel.route import Hop
from p2p.tunnel.tunnel import TunnelError, TunnelState

BASE_PORT = 6501
NAMES = ["init", "r1", "r2", "r3", "r4", "dest"]


def make_nodes(tmp_path: Path, base_port: int) -> list[Node]:
    nodes = []
    for i, name in enumerate(NAMES):
        cfg = NodeConfig(
            node_id=name, host="127.0.0.1", port=base_port + i,
            state_dir=str(tmp_path / f"st_{name}_{base_port}"),
            protocol_version=1, max_frame_payload=1048576,
            connection_timeout=8.0, rpc_timeout=8.0,
        )
        nodes.append(Node(cfg))
    return nodes


async def start_nodes(nodes: list[Node]) -> None:
    for node in nodes:
        await node.start()


async def stop_nodes(nodes: list[Node]) -> None:
    for node in nodes:
        try:
            await node.stop()
        except Exception:
            pass


def contact_of(node: Node) -> Contact:
    return Contact(
        node_id=node.identity.node_id,
        public_key=node.identity.public_key_bytes,
        host=node.config.host,
        port=node.config.port,
    )


async def connect_all(nodes: list[Node]) -> None:
    for node in nodes:
        for other in nodes:
            if other is not node:
                await node.add_contact(contact_of(other))


def hop_of(node: Node) -> Hop:
    return Hop(
        node_id=node.identity.node_id,
        host=node.config.host,
        port=node.config.port,
    )


@pytest.fixture
async def net(tmp_path: Path):
    nodes = make_nodes(tmp_path, BASE_PORT)
    await start_nodes(nodes)
    await connect_all(nodes)
    yield nodes
    await stop_nodes(nodes)


@pytest.fixture
async def net2(tmp_path: Path):
    nodes = make_nodes(tmp_path, BASE_PORT + 10)
    await start_nodes(nodes)
    await connect_all(nodes)
    yield nodes
    await stop_nodes(nodes)


@pytest.fixture
async def net3(tmp_path: Path):
    nodes = make_nodes(tmp_path, BASE_PORT + 20)
    await start_nodes(nodes)
    await connect_all(nodes)
    yield nodes
    await stop_nodes(nodes)


@pytest.fixture
async def net4(tmp_path: Path):
    nodes = make_nodes(tmp_path, BASE_PORT + 30)
    await start_nodes(nodes)
    await connect_all(nodes)
    yield nodes
    await stop_nodes(nodes)


@pytest.fixture
async def net5(tmp_path: Path):
    nodes = make_nodes(tmp_path, BASE_PORT + 40)
    await start_nodes(nodes)
    await connect_all(nodes)
    yield nodes
    await stop_nodes(nodes)


@pytest.mark.asyncio
async def test_tunnel_build_and_send(net) -> None:
    init, r1, r2, r3, r4, dest = net
    session = await init.tunnel_build(hop_of(dest), min_relays=2)
    assert session.sm.state is TunnelState.ACTIVE
    events = [e.event for e in session.sm.trace]
    assert "BUILD_STARTED" in events
    assert "BUILD_COMPLETED" in events
    states = [e.from_state for e in session.sm.trace] + [
        session.sm.trace[-1].to_state
    ]
    assert "BUILDING" in states and "ACTIVE" in states
    assert session.route.relay_count() >= 2
    ids = [h.node_id for h in session.route.full_path]
    assert len(ids) == len(set(ids))
    assert dest.identity.node_id not in [h.node_id for h in session.route.relays]
    forwarded: dict[str, list[int]] = {"r1": [], "r2": [], "r3": [], "r4": []}
    original_send = Node.tunnel_send

    async def spy(self, hop, frame_type, payload_dict, *, timeout=None):
        if self.config.node_id in forwarded:
            forwarded[self.config.node_id].append(frame_type)
        return await original_send(
            self, hop, frame_type, payload_dict, timeout=timeout,
        )

    Node.tunnel_send = spy
    try:
        text = "привет, туннель! 12345"
        record = await init.tunnel_send_via(session, text)
    finally:
        Node.tunnel_send = original_send
    assert record["ack_status"] == "delivered"
    assert record["text"] == text
    assert len(dest.tunnel_messages) == 1
    assert dest.tunnel_messages[0]["text"] == text
    assert dest.tunnel_messages[0]["message_id"] == record["message_id"]
    relayed = sum(1 for v in forwarded.values() if FRAME_TYPE_TUNNEL_DATA in v)
    assert relayed >= 1, f"ретрансляторы не пересылали DATA: {forwarded}"
    assert len(session.history) == 1
    assert session.history[0]["message_id"] == record["message_id"]


@pytest.mark.asyncio
async def test_tunnel_relay_opacity(net2, monkeypatch) -> None:
    init, r1, r2, r3, r4, dest = net2
    session = await init.tunnel_build(hop_of(dest), min_relays=2)

    marker = "SECRET_MARKER_9f8e7d6c"
    text = f"сообщение {marker} с секретом"

    captured: dict[str, list[dict]] = {"r1": [], "r2": [], "r3": [], "r4": []}
    original_send = Node.tunnel_send

    async def spy(self, hop, frame_type, payload_dict, *, timeout=None):
        if self.config.node_id in captured:
            captured[self.config.node_id].append(payload_dict)
        return await original_send(
            self, hop, frame_type, payload_dict, timeout=timeout,
        )

    monkeypatch.setattr(Node, "tunnel_send", spy)
    record = await init.tunnel_send_via(session, text)
    assert record["ack_status"] == "delivered"
    assert any(marker in m["text"] for m in dest.tunnel_messages)
    for node_name, payloads in captured.items():
        for payload in payloads:
            blob = repr(payload)
            assert marker not in blob, (
                f"{node_name}: открытый текст просочился в payload: {blob}"
            )
        data_payloads = [
            p for p in payloads if "ciphertext" in p
        ]
        if node_name in ("r1", "r2", "r3", "r4"):
            pass  
    any_ciphertext = any(
        "ciphertext" in p
        for payloads in captured.values() for p in payloads
    )
    assert any_ciphertext, "ни один ретранслятор не пересылал ciphertext"


@pytest.mark.asyncio
async def test_tunnel_recovery(net3) -> None:
    init, r1, r2, r3, r4, dest = net3
    session = await init.tunnel_build(hop_of(dest), min_relays=2)
    assert session.sm.state is TunnelState.ACTIVE

    used_relays = [h.node_id for h in session.route.relays]
    victim = next(
        n for n in (r1, r2, r3, r4) if n.identity.node_id in used_relays
    )
    await victim.stop()

    text = "доставка после отказа ретранслятора"
    record = await init.tunnel_send_via(session, text)

    assert record["ack_status"] == "delivered"
    assert record["text"] == text
    assert any(m["text"] == text for m in dest.tunnel_messages)

    events = [e.event for e in session.sm.trace]
    assert "RELAY_FAILED" in events, f"нет RELAY_FAILED: {events}"
    degraded = [e for e in session.sm.trace if e.to_state == "DEGRADED"]
    assert degraded, "туннель не переходил в DEGRADED"
    assert session.sm.state is TunnelState.DEAD  

    active = init.tunnel_manager.active_sessions()
    assert len(active) >= 1
    new_session = active[0]
    assert new_session.sm.state is TunnelState.ACTIVE
    new_ids = [h.node_id for h in new_session.route.relays]
    assert victim.identity.node_id not in new_ids
    assert new_session.route.relay_count() >= 2


@pytest.mark.asyncio
async def test_tunnel_dedup_and_replay(net4) -> None:
    init, r1, r2, r3, r4, dest = net4
    session = await init.tunnel_build(hop_of(dest), min_relays=2)
    tunnel_id = session.tunnel_id

    rs = dest.tunnel_manager.relays.get(tunnel_id)
    assert rs is not None and rs.role == "dest"

    message_id = b"\xAA" * 16
    text = "идемпотентное сообщение"
    plaintext = message_id + struct.pack(">H", len(text.encode())) + text.encode()
    counter = rs.counter_high + 1
    nonce = nonce_from_counter(counter)
    ct = aead_encrypt(rs.keys.k_s2d, nonce, plaintext, tunnel_id)
    payload = {
        "tunnel_id": tunnel_id.hex(),
        "counter": counter,
        "ciphertext": ct.hex(),
        "ttl": 8,
    }

    tm = dest.tunnel_manager
    resp1 = await tm.on_data(dict(payload))
    assert resp1["status"] == "ok"
    assert len(dest.tunnel_messages) == 1

    resp2 = await tm.on_data(dict(payload))
    assert resp2["status"] == "error"
    assert "replay" in resp2["reason"]
    assert len(dest.tunnel_messages) == 1

    counter2 = rs.counter_high + 1
    nonce2 = nonce_from_counter(counter2)
    ct2 = aead_encrypt(rs.keys.k_s2d, nonce2, plaintext, tunnel_id)
    payload2 = {
        "tunnel_id": tunnel_id.hex(),
        "counter": counter2,
        "ciphertext": ct2.hex(),
        "ttl": 8,
    }
    resp3 = await tm.on_data(payload2)
    assert resp3["status"] == "ok"
    assert len(dest.tunnel_messages) == 1, "дубль message_id обработан повторно"


@pytest.mark.asyncio
async def test_tunnel_three_relays(net5) -> None:
    init, r1, r2, r3, r4, dest = net5
    session = await init.tunnel_build(hop_of(dest), min_relays=3)

    assert session.route.relay_count() == 3
    ids = [h.node_id for h in session.route.full_path]
    assert len(ids) == len(set(ids))

    text = "сообщение через три ретранслятора"
    record = await init.tunnel_send_via(session, text)
    assert record["ack_status"] == "delivered"
    assert any(m["text"] == text for m in dest.tunnel_messages)


@pytest.mark.asyncio
async def test_tunnel_close(net) -> None:
    init, r1, r2, r3, r4, dest = net
    session = await init.tunnel_build(hop_of(dest), min_relays=2)
    await init.tunnel_close(session)
    assert session.sm.state is TunnelState.DEAD
    events = [e.event for e in session.sm.trace]
    assert "CLOSE_STARTED" in events and "CLOSED" in events
