from __future__ import annotations
import asyncio
import time
import pytest
from p2p.netem import NetEm, NetEmProfile


async def test_no_conditions_passes_through():
    netem = NetEm(NetEmProfile())
    assert await netem.before_send() is False
    assert netem.stats.applied == 1
    assert netem.stats.dropped == 0


async def test_loss_drops_packets():
    netem = NetEm(NetEmProfile(loss_pct=100.0, seed=42))
    results = [await netem.before_send() for _ in range(10)]
    assert all(results)
    assert netem.stats.dropped == 10
    assert netem.stats.applied == 10


async def test_zero_loss_never_drops():
    netem = NetEm(NetEmProfile(loss_pct=0.0, seed=7))
    results = [await netem.before_send() for _ in range(50)]
    assert not any(results)
    assert netem.stats.dropped == 0


async def test_partial_loss_rate():
    netem = NetEm(NetEmProfile(loss_pct=50.0, seed=123))
    results = [await netem.before_send() for _ in range(2000)]
    dropped = sum(results)
    assert 800 < dropped < 1200, f"доля потерь вне нормы: {dropped}/2000"


async def test_delay_applied():
    netem = NetEm(NetEmProfile(delay_ms=50.0, seed=1))
    t0 = time.monotonic()
    await netem.before_send()
    dt = time.monotonic() - t0
    assert dt >= 0.045  


async def test_jitter_bounds():
    netem = NetEm(NetEmProfile(delay_ms=30.0, jitter_ms=20.0, seed=5))
    for _ in range(10):
        t0 = time.monotonic()
        await netem.before_send()
        dt_ms = (time.monotonic() - t0) * 1000.0
        assert 8.0 <= dt_ms <= 200.0, f"задержка вне границ: {dt_ms}"


async def test_stats_reset():
    netem = NetEm(NetEmProfile(delay_ms=1.0, seed=2))
    await netem.before_send()
    await netem.before_send()
    assert netem.stats.applied == 2
    netem.reset()
    assert netem.stats.applied == 0
    assert netem.stats.dropped == 0
    assert netem.stats.delay_total_ms == 0.0


def test_profile_describe():
    p = NetEmProfile(delay_ms=10, jitter_ms=5, loss_pct=2)
    text = p.describe()
    assert "delay=10" in text
    assert "loss=2" in text
    assert "jitter" in text


def test_config_carries_netem_fields():
    from p2p.config import NodeConfig

    cfg = NodeConfig(
        node_id="x", host="127.0.0.1", port=1, state_dir="/tmp/x",
        protocol_version=1, max_frame_payload=1024,
        connection_timeout=1.0, rpc_timeout=1.0,
        netem_delay_ms=25.0, netem_jitter_ms=5.0, netem_loss_pct=1.5,
    )
    assert cfg.netem_delay_ms == 25.0
    assert cfg.netem_jitter_ms == 5.0
    assert cfg.netem_loss_pct == 1.5

    cfg2 = NodeConfig(
        node_id="y", host="127.0.0.1", port=2, state_dir="/tmp/y",
        protocol_version=1, max_frame_payload=1024,
        connection_timeout=1.0, rpc_timeout=1.0,
    )
    assert cfg2.netem_delay_ms == 0.0
    assert cfg2.netem_loss_pct == 0.0
