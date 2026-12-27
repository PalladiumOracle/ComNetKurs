from __future__ import annotations
import asyncio
import csv
import json
import sys
import time
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from p2p.config import NodeConfig
from p2p.dht.routing import Contact
from p2p.logging_setup import setup_logging
from p2p.node.node import Node
from p2p.protocol.frame import FRAME_TYPE_TUNNEL_DATA
from p2p.tunnel.route import Hop
from p2p.tunnel.tunnel import TunnelState

BASE_PORT = 6701
NAMES = ["init", "r1", "r2", "r3", "r4", "dest"]
RELAY_NAMES = {"r1", "r2", "r3", "r4"}


def make_nodes(project_root: Path, base_port: int) -> list[Node]:
    nodes = []
    for i, name in enumerate(NAMES):
        cfg = NodeConfig(
            node_id=name, host="127.0.0.1", port=base_port + i,
            state_dir=str(project_root / "data" / "state" / f"e5_{name}_{base_port}"),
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


async def connect_all(nodes: list[Node]) -> None:
    for node in nodes:
        for other in nodes:
            if other is not node:
                await node.add_contact(contact_of(other))


async def stop_nodes(nodes: list[Node]) -> None:
    for node in nodes:
        try:
            await node.stop()
        except Exception:
            pass


def fsm_rows(session) -> list[dict]:
    return [
        {
            "ts": round(e.ts, 6),
            "from": e.from_state,
            "event": e.event,
            "to": e.to_state,
            "detail": e.detail,
        }
        for e in session.sm.trace
    ]


async def main() -> None:
    project_root = Path(__file__).resolve().parents[1]
    out_dir = project_root / "data" / "check" / "E5"
    out_dir.mkdir(parents=True, exist_ok=True)
    setup_logging("e5", "INFO", project_root / "logs")

    results: dict[str, object] = {"checks": {}, "scenarios": []}
    failures: list[str] = []

    def check(name: str, ok: bool, detail: str = "") -> None:
        results["checks"][name] = {"ok": ok, "detail": detail}
        mark = "OK " if ok else "FAIL"
        print(f"  [{mark}] {name}" + (f" — {detail}" if detail else ""))
        if not ok:
            failures.append(name)

    print("\nСцена 1: базовый туннель (init -> r* -> dest)")
    nodes = make_nodes(project_root, BASE_PORT)
    for n in nodes:
        await n.start()
    await connect_all(nodes)
    init, r1, r2, r3, r4, dest = nodes

    session = await init.tunnel_build(hop_of(dest), min_relays=2)
    check("E5-1 relay_count>=2", session.route.relay_count() >= 2,
          f"retreat={session.route.relay_count()}")
    path_ids = [h.node_id for h in session.route.full_path]
    check("E5-1 нет петель", len(path_ids) == len(set(path_ids)))
    check("E5-1 dest не среди ретрансляторов",
          dest.identity.node_id not in [h.node_id for h in session.route.relays])
    check("E5-2 состояние ACTIVE", session.sm.state is TunnelState.ACTIVE)
    events = [e.event for e in session.sm.trace]
    check("E5-2 трасса BUILD_STARTED/BUILD_COMPLETED",
          "BUILD_STARTED" in events and "BUILD_COMPLETED" in events)

    forwarded: dict[str, list[int]] = {n: [] for n in RELAY_NAMES}
    captured: dict[str, list[dict]] = {n: [] for n in RELAY_NAMES}
    original_send = Node.tunnel_send

    async def spy(self, hop, frame_type, payload_dict, *, timeout=None):
        if self.config.node_id in forwarded:
            forwarded[self.config.node_id].append(frame_type)
            captured[self.config.node_id].append(payload_dict)
        return await original_send(
            self, hop, frame_type, payload_dict, timeout=timeout,
        )

    Node.tunnel_send = spy
    try:
        marker = "SECRET_E5_4a1b"
        text = f"секретное сообщение {marker}"
        t0 = time.time()
        record = await init.tunnel_send_via(session, text)
        latency = time.time() - t0
    finally:
        Node.tunnel_send = original_send

    check("E5-5 ack_status==delivered", record["ack_status"] == "delivered")
    check("E5-5 текст совпадает", record["text"] == text)
    check("E5-5 получатель получил сообщение",
          any(m["text"] == text for m in dest.tunnel_messages))
    relayed = sum(1 for v in forwarded.values() if FRAME_TYPE_TUNNEL_DATA in v)
    check("E5-3 ретранслятор переслал DATA", relayed >= 1,
          f"retreat переславших={relayed}")

    leaked = [
        name for name, payloads in captured.items()
        if any(marker in repr(p) for p in payloads)
    ]
    check("E5-4 непрозрачность (нет открытого текста у ретрансляторов)",
          not leaked, f"утечка у: {leaked}" if leaked else "")
    any_ct = any("ciphertext" in p for ps in captured.values() for p in ps)
    check("E5-4 ретрансляторы видят ciphertext", any_ct)

    results["scenarios"].append({
        "scene": "basic",
        "tunnel_id": session.tunnel_id.hex(),
        "relays": [h.address() for h in session.route.relays],
        "dest": session.route.dest.address(),
        "relay_count": session.route.relay_count(),
        "latency_sec": round(latency, 6),
        "fsm_trace": fsm_rows(session),
        "dest_messages": dest.tunnel_messages,
        "history": session.history,
    })

    await stop_nodes(nodes)

    print("\nСцена 2: отказ ретранслятора -> перестроение")
    nodes = make_nodes(project_root, BASE_PORT + 10)
    for n in nodes:
        await n.start()
    await connect_all(nodes)
    init, r1, r2, r3, r4, dest = nodes

    session = await init.tunnel_build(hop_of(dest), min_relays=2)
    used = [h.node_id for h in session.route.relays]
    victim = next(n for n in (r1, r2, r3, r4) if n.identity.node_id in used)
    await victim.stop()

    text = "доставка после отказа ретранслятора"
    record = await init.tunnel_send_via(session, text)
    check("E5-6 доставка после отказа", record["ack_status"] == "delivered")
    ev = [e.event for e in session.sm.trace]
    check("E5-6 RELAY_FAILED в трассе", "RELAY_FAILED" in ev, str(ev))
    check("E5-6 переход в DEGRADED",
          any(e.to_state == "DEGRADED" for e in session.sm.trace))
    active = init.tunnel_manager.active_sessions()
    check("E5-6 новый туннель активен", len(active) >= 1)
    if active:
        new_ids = [h.node_id for h in active[0].route.relays]
        check("E5-6 мёртвый узел исключён",
              victim.identity.node_id not in new_ids)

    results["scenarios"].append({
        "scene": "recovery",
        "victim": victim.config.node_id,
        "old_tunnel_id": session.tunnel_id.hex(),
        "old_fsm_trace": fsm_rows(session),
        "new_relays": [h.address() for h in active[0].route.relays] if active else [],
        "dest_messages": dest.tunnel_messages,
    })
    await stop_nodes(nodes)

    print("\nСцена 3: три ретранслятора")
    nodes = make_nodes(project_root, BASE_PORT + 20)
    for n in nodes:
        await n.start()
    await connect_all(nodes)
    init, r1, r2, r3, r4, dest = nodes

    session = await init.tunnel_build(hop_of(dest), min_relays=3)
    check("E5-7 relay_count==3", session.route.relay_count() == 3,
          f"retreat={session.route.relay_count()}")
    text = "через три ретранслятора"
    record = await init.tunnel_send_via(session, text)
    check("E5-7 доставка", record["ack_status"] == "delivered")

    results["scenarios"].append({
        "scene": "three_relays",
        "tunnel_id": session.tunnel_id.hex(),
        "relays": [h.address() for h in session.route.relays],
        "relay_count": session.route.relay_count(),
        "fsm_trace": fsm_rows(session),
    })
    await stop_nodes(nodes)

    (out_dir / "e5_results.json").write_text(
        json.dumps(results, ensure_ascii=False, indent=2), encoding="utf-8",
    )
    with open(out_dir / "e5_checks.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["check", "ok", "detail"])
        for name, info in results["checks"].items():
            w.writerow([name, info["ok"], info["detail"]])

    print("\n" + "=" * 60)
    if failures:
        print(f"Проваленных проверок: {len(failures)}: {failures}")
    else:
        print(f"Все проверки E5 пройдены ({len(results['checks'])}).")
    print(f"Результаты: {out_dir / 'e5_results.json'}")
    print(f"Таблица:    {out_dir / 'e5_checks.csv'}")


if __name__ == "__main__":
    asyncio.run(main())
