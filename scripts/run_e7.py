from __future__ import annotations
import asyncio
import csv
import hashlib
import json
import os
import random
import sys
import time
from pathlib import Path
import yaml
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from p2p.config import NodeConfig
from p2p.dht.lookup import IterativeLookup
from p2p.dht.routing import Contact
from p2p.dht.xor import xor_distance
from p2p.filetransfer import FileChunker
from p2p.logging_setup import setup_logging
from p2p.netem import NetEm, NetEmProfile
from p2p.node.node import Node
from p2p.tunnel.route import Hop

BASE_PORT = 7301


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


def make_node(project_root: Path, name: str, port: int) -> Node:
    cfg = NodeConfig(
        node_id=name, host="127.0.0.1", port=port,
        state_dir=str(project_root / "data" / "state" / f"e7_{name}"),
        protocol_version=1, max_frame_payload=1048576,
        connection_timeout=8.0, rpc_timeout=8.0,
    )
    return Node(cfg)


async def stop_all(nodes: list[Node]) -> None:
    for node in nodes:
        try:
            await node.stop()
        except Exception:
            pass


async def do_lookup(node: Node, target_id: bytes) -> dict:
    bootstrap = node.routing.all_contacts()
    if not bootstrap:
        return {"ok": False, "rpc": 0, "iters": 0, "found": 0}
    lookup = IterativeLookup(
        node, target_id,
        alpha=node.config.alpha, k=node.config.lookup_k,
    )
    t0 = time.time()
    closest = await lookup.run(bootstrap)
    return {
        "ok": len(closest) > 0,
        "rpc": lookup.rpc_count,
        "iters": lookup.iterations,
        "found": len(closest),
        "latency": round(time.time() - t0, 6),
    }


def generate_extension_plan(out_dir: Path, base_n: int, add_n: int,
                            base_port: int) -> dict:
    plan = {
        "generated_at": time.time(),
        "base_nodes": base_n,
        "added_nodes": add_n,
        "total_nodes": base_n + add_n,
        "bootstrap_topology": "star",
        "extension_strategy": (
            "Новые узлы подключаются к 2 случайным существующим узлам "
            "(bootstrap-контакты). Далее итеративный lookup распространяет "
            "их контакты по сети (alpha=3, k=8). Центральный список не "
            "используется."
        ),
        "nodes": [],
    }
    for i in range(base_n + add_n):
        plan["nodes"].append({
            "name": f"x{i:02d}",
            "port": base_port + i,
            "role": "base" if i < base_n else "added",
            "bootstrap_contacts": (
                [f"x00:{base_port}"] if i > 0 else []
            ) if i < base_n else [
                f"x00:{base_port}", f"x{(i * 7) % base_n:02d}:{base_port + (i * 7) % base_n}",
            ],
        })
    (out_dir / "extension_plan.json").write_text(
        json.dumps(plan, ensure_ascii=False, indent=2), encoding="utf-8",
    )
    return plan


def generate_stand_config(out_dir: Path, plan: dict) -> Path:
    cfg_dir = out_dir / "stand_configs"
    cfg_dir.mkdir(parents=True, exist_ok=True)
    for node in plan["nodes"]:
        cfg = {
            "node_id": node["name"],
            "host": "127.0.0.1",
            "port": node["port"],
            "state_dir": f"data/state/e7_{node['name']}",
            "protocol_version": 1,
            "max_frame_payload": 1048576,
            "connection_timeout": 8.0,
            "rpc_timeout": 8.0,
            "k_bucket_size": 8,
            "alpha": 3,
            "lookup_k": 8,
            "log_level": "INFO",
            "netem_delay_ms": 0.0,
            "netem_jitter_ms": 0.0,
            "netem_loss_pct": 0.0,
        }
        path = cfg_dir / f"{node['name']}.yaml"
        path.write_text(
            yaml.safe_dump(cfg, allow_unicode=True, sort_keys=False),
            encoding="utf-8",
        )
    return cfg_dir


async def main() -> None:
    project_root = Path(__file__).resolve().parents[1]
    out_dir = project_root / "data" / "check" / "E7"
    out_dir.mkdir(parents=True, exist_ok=True)
    setup_logging("e7", "INFO", project_root / "logs")
    rng = random.Random(20261225)

    results: dict[str, object] = {"checks": {}, "scenes": []}
    failures: list[str] = []

    def check(name: str, ok: bool, detail: str = "") -> None:
        results["checks"][name] = {"ok": ok, "detail": detail}
        mark = "OK " if ok else "FAIL"
        print(f"  [{mark}] {name}" + (f" — {detail}" if detail else ""))
        if not ok:
            failures.append(name)

    print("\nРасширение сети")
    base_n, add_n = 6, 4
    plan = generate_extension_plan(out_dir, base_n, add_n, BASE_PORT)
    cfg_dir = generate_stand_config(out_dir, plan)
    check("E7-2 план расширения сгенерирован",
          (out_dir / "extension_plan.json").exists(),
          f"узлов в плане: {len(plan['nodes'])}")
    check("E7-3 конфиги стенда сгенерированы",
          len(list(cfg_dir.glob("*.yaml"))) == base_n + add_n,
          f"каталог: {cfg_dir}")

    base_nodes = [
        make_node(project_root, f"x{i:02d}", BASE_PORT + i)
        for i in range(base_n)
    ]
    for n in base_nodes:
        await n.start()
    for other in base_nodes[1:]:
        await base_nodes[0].add_contact(contact_of(other))
        await other.add_contact(contact_of(base_nodes[0]))

    for i in range(12):
        src = base_nodes[i % base_n]
        target = rng.choice(base_nodes).identity.node_id
        await do_lookup(src, target)

    added_nodes = [
        make_node(project_root, f"x{base_n + i:02d}", BASE_PORT + base_n + i)
        for i in range(add_n)
    ]
    for n in added_nodes:
        await n.start()
    for i, n in enumerate(added_nodes):
        anchors = rng.sample(base_nodes, 2)
        for a in anchors:
            await n.add_contact(contact_of(a))
            await a.add_contact(contact_of(n))

    ext_lookups = []
    all_nodes = base_nodes + added_nodes
    for i in range(20):
        src = all_nodes[i % len(all_nodes)]
        target = rng.choice(all_nodes).identity.node_id
        st = await do_lookup(src, target)
        st["src"] = src.config.node_id
        ext_lookups.append(st)
    ext_ok = sum(1 for s in ext_lookups if s["ok"])
    check("E7-2/E7-3 lookup в расширенной сети (>=80% успеха)",
          ext_ok >= len(ext_lookups) * 0.8,
          f"успех={ext_ok}/{len(ext_lookups)}")

    found_new = 0
    for n in added_nodes:
        st = await do_lookup(base_nodes[0], n.identity.node_id)
        if st["ok"]:
            found_new += 1
    check("E7-2 новые узлы доступны из базовой сети",
          found_new == add_n, f"найдено={found_new}/{add_n}")

    results["scenes"].append({
        "scene": "extension",
        "base_n": base_n, "add_n": add_n,
        "plan_file": str(out_dir / "extension_plan.json"),
        "config_dir": str(cfg_dir),
        "lookup_stats": ext_lookups,
        "lookup_ok": ext_ok,
        "new_nodes_found": found_new,
    })
    await stop_all(all_nodes)


    print("\nGередача файла")
    nodes_b = [
        make_node(project_root, "fsender", BASE_PORT + 100),
        make_node(project_root, "fdest", BASE_PORT + 101),
    ]
    for n in nodes_b:
        await n.start()
    sender, dest = nodes_b
    await sender.add_contact(contact_of(dest))
    await dest.add_contact(contact_of(sender))

    block_a = os.urandom(4096)
    block_b = os.urandom(4096)
    data = block_a + block_b + block_a + block_a + block_b + os.urandom(1000)
    name = "e7_file.bin"

    t0 = time.time()
    stats = await sender.send_file(
        hop_of(dest), data, name, block_size=4096, timeout=8.0,
    )
    transfer_dt = time.time() - t0

    chunker = FileChunker(block_size=4096)
    expected_blocks = len(list(chunker.iter_blocks(data)))
    unique_hashes = len({hashlib.sha256(c).hexdigest()
                         for _, c in chunker.iter_blocks(data)})

    received = dest.received_files.get(bytes.fromhex(stats["file_id"]))
    check("E7-4 файл передан поблочно", stats["sent_blocks"] == expected_blocks,
          f"блоков={stats['sent_blocks']}/{expected_blocks}")
    check("E7-4 корневой SHA-256 совпал",
          received == data and
          hashlib.sha256(received).hexdigest() == stats["file_id"])
    check("E7-4 дедупликация повторяющихся блоков",
          stats["unique_blocks"] < stats["total_blocks"],
          f"уникальных={stats['unique_blocks']} из {stats['total_blocks']} "
          f"(ожидалось {unique_hashes})")

    results["scenes"].append({
        "scene": "file_transfer",
        "file_name": name,
        "file_size": len(data),
        "total_blocks": stats["total_blocks"],
        "unique_blocks": stats["unique_blocks"],
        "root_sha256": stats["file_id"],
        "integrity_ok": received == data,
        "duration_sec": round(transfer_dt, 6),
        "retries": stats["retries"],
    })
    await stop_all(nodes_b)

    print("\nNetem-условия")
    nodes_c = [
        make_node(project_root, "nsender", BASE_PORT + 200),
        make_node(project_root, "nrelay1", BASE_PORT + 201),
        make_node(project_root, "nrelay2", BASE_PORT + 202),
        make_node(project_root, "nrecv", BASE_PORT + 203),
    ]
    for n in nodes_c:
        await n.start()
    cs, cr1, cr2, cd = nodes_c
    for a in nodes_c:
        for b in nodes_c:
            if a is not b:
                await a.add_contact(contact_of(b))

    netem_delay = NetEm(NetEmProfile(delay_ms=30.0, jitter_ms=10.0, seed=11))
    data_c = os.urandom(8192)
    t0 = time.time()
    stats_c1 = await cs.send_file(
        hop_of(cd), data_c, "delayed.bin", block_size=4096,
        netem=netem_delay, timeout=8.0,
    )
    dt_c1 = time.time() - t0
    recv_c1 = cd.received_files.get(bytes.fromhex(stats_c1["file_id"]))
    check("E7-6 файл доставлен при задержке (целостность)",
          recv_c1 == data_c, f"время={dt_c1:.3f}s")

    netem_loss = NetEm(NetEmProfile(loss_pct=30.0, seed=22))
    data_c2 = os.urandom(8192)
    stats_c2 = await cs.send_file(
        hop_of(cd), data_c2, "lossy.bin", block_size=4096,
        netem=netem_loss, timeout=8.0,
    )
    recv_c2 = cd.received_files.get(bytes.fromhex(stats_c2["file_id"]))
    check("E7-6 файл доставлен при 30% потерь (повторы)",
          recv_c2 == data_c2 and stats_c2["retries"] > 0,
          f"повторов={stats_c2['retries']}, потеряно пакетов={netem_loss.stats.dropped}")

    session = await cs.tunnel_build(hop_of(cd), min_relays=2, max_hops=4)
    text = "сообщение в сложных условиях"
    rec = None
    tunnel_retries = 0
    for _ in range(8):
        if await netem_loss.before_send():
            tunnel_retries += 1
            continue  
        try:
            rec = await cs.tunnel_send_via(session, text, timeout=15.0)
            break
        except Exception:
            tunnel_retries += 1
            continue
    check("E7-6 туннельное сообщение доставлено под netem",
          rec is not None and rec["ack_status"] == "delivered"
          and any(m["text"] == text for m in cd.tunnel_messages),
          f"повторов={tunnel_retries}, "
          f"ack={rec['ack_status'] if rec else 'нет'}")

    results["scenes"].append({
        "scene": "netem",
        "delay_profile": netem_delay.profile.describe(),
        "loss_profile": netem_loss.profile.describe(),
        "file_delay": {
            "duration_sec": round(dt_c1, 6),
            "integrity_ok": recv_c1 == data_c,
            "blocks": stats_c1["total_blocks"],
        },
        "file_loss": {
            "retries": stats_c2["retries"],
            "packets_dropped": netem_loss.stats.dropped,
            "integrity_ok": recv_c2 == data_c2,
        },
        "tunnel": {
            "ack_status": rec["ack_status"] if rec else None,
            "tunnel_id": session.tunnel_id.hex(),
            "retries": tunnel_retries,
        },
    })
    await stop_all(nodes_c)

    (out_dir / "e7_results.json").write_text(
        json.dumps(results, ensure_ascii=False, indent=2), encoding="utf-8",
    )
    with open(out_dir / "e7_checks.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["check", "ok", "detail"])
        for name, info in results["checks"].items():
            w.writerow([name, info["ok"], info["detail"]])

    print("\n" + "=" * 60)
    if failures:
        print(f"Проваленных проверок: {len(failures)}: {failures}")
    else:
        print(f"Все проверки E7 пройдены ({len(results['checks'])}).")
    print(f"Результаты: {out_dir / 'e7_results.json'}")
    print(f"План:       {out_dir / 'extension_plan.json'}")
    print(f"Конфиги:    {out_dir / 'stand_configs'}")


if __name__ == "__main__":
    asyncio.run(main())
