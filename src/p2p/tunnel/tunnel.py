from __future__ import annotations
import asyncio
import logging
import os
import struct
import time
from collections import OrderedDict
from dataclasses import dataclass, field
from enum import Enum
from typing import Optional
from p2p.identity.identity import Identity
from p2p.protocol.frame import (
    FRAME_TYPE_TUNNEL_BUILD,
    FRAME_TYPE_TUNNEL_BUILD_ACK,
    FRAME_TYPE_TUNNEL_BUILD_ERROR,
    FRAME_TYPE_TUNNEL_CLOSE,
    FRAME_TYPE_TUNNEL_DATA,
    FRAME_TYPE_TUNNEL_DATA_ACK,
    FRAME_TYPE_TUNNEL_ERROR,
    FRAME_TYPE_TUNNEL_RELAY_ACK,
    PROTOCOL_VERSION,
    Frame,
    FrameHeader,
)
from p2p.tunnel.crypto import (
    aead_decrypt,
    aead_encrypt,
    derive_keys,
    generate_x25519_pair,
    nonce_from_counter,
    random_tunnel_id,
    transcript_build_bytes,
    transcript_bytes,
    TunnelCryptoError,
)
from p2p.tunnel.route import (
    Hop,
    RouteError,
    TunnelRoute,
    build_route,
    validate_route,
)
from p2p.transport.connection import connect_and_send

logger = logging.getLogger(__name__)

MESSAGE_ID_SIZE = 16
MAX_DEDUP_ENTRIES = 10000
MAX_HISTORY_ENTRIES = 1000


class TunnelState(Enum):
    BUILDING = "BUILDING"
    ACTIVE = "ACTIVE"
    DEGRADED = "DEGRADED"
    CLOSING = "CLOSING"
    DEAD = "DEAD"


class TunnelError(RuntimeError):
    pass


@dataclass
class TraceEntry:
    ts: float
    from_state: str
    event: str
    to_state: str
    detail: str = ""

    def to_dict(self) -> dict:
        return {
            "ts": round(self.ts, 6),
            "from": self.from_state,
            "event": self.event,
            "to": self.to_state,
            "detail": self.detail,
        }


class StateMachine:
    def __init__(self, initial: TunnelState = TunnelState.BUILDING) -> None:
        self.state = initial
        self.trace: list[TraceEntry] = []

    def transition(
        self, event: str, to: TunnelState, detail: str = ""
    ) -> None:
        entry = TraceEntry(
            ts=time.time(),
            from_state=self.state.value,
            event=event,
            to_state=to.value,
            detail=detail,
        )
        self.trace.append(entry)
        self.state = to
        logger.info(
            "Tunnel FSM: %s --%s--> %s %s",
            entry.from_state, event, to.value, detail,
        )

    def trace_dicts(self) -> list[dict]:
        return [e.to_dict() for e in self.trace]


@dataclass
class RelayState:
    tunnel_id: bytes
    role: str  
    initiator: Hop
    prev: Optional[Hop]  
    next_hop: Hop
    full_path: tuple[Hop, ...]
    e_s_pub: bytes
    keys: Optional[object] = None  
    counter_high: int = -1  
    sm: StateMachine = field(default_factory=StateMachine)

    def path_ids(self) -> list[bytes]:
        return [h.node_id for h in self.full_path]


@dataclass
class TunnelSession:    
    tunnel_id: bytes
    route: TunnelRoute
    e_s_priv: bytes
    e_s_pub: bytes
    sm: StateMachine = field(default_factory=StateMachine)
    keys: Optional[object] = None
    counter: int = 0
    pending_acks: dict[bytes, asyncio.Future] = field(default_factory=dict)
    history: list[dict] = field(default_factory=list)
    failed_relay_ids: set[bytes] = field(default_factory=set)

    def next_counter(self) -> int:
        self.counter += 1
        return self.counter


class TunnelManager:
    def __init__(self, node) -> None:
        self.node = node
        self.sessions: dict[bytes, TunnelSession] = {}
        self.relays: dict[bytes, RelayState] = {}
        self._seen_message_ids: OrderedDict[bytes, None] = OrderedDict()

    def _hop_dict(self, hop: Hop) -> dict:
        return {
            "node_id": hop.node_id_hex,
            "host": hop.host,
            "port": hop.port,
        }

    def _hop_from_dict(self, d: dict) -> Hop:
        return Hop(
            node_id=bytes.fromhex(d["node_id"]),
            host=d["host"],
            port=int(d["port"]),
        )

    def _verify_source(self, payload: dict) -> None:
        import hashlib

        source_pub = bytes.fromhex(payload["source_pub"])
        source_node_id = bytes.fromhex(payload["source_node_id"])
        if hashlib.sha256(source_pub).digest() != source_node_id:
            raise TunnelError("source_pub не соответствует source_node_id")
        tunnel_id = bytes.fromhex(payload["tunnel_id"])
        path_ids = [
            bytes.fromhex(h["node_id"]) for h in payload["relays"]
        ] + [bytes.fromhex(payload["dest"]["node_id"])]
        e_s_pub = bytes.fromhex(payload["e_s_pub"])
        partial = transcript_build_bytes(tunnel_id, path_ids, e_s_pub)
        sig = bytes.fromhex(payload["sig"])
        if not Identity.verify(source_pub, sig, partial):
            raise TunnelError("Подпись TUNNEL_BUILD не прошла проверку")

    async def build_tunnel(
        self,
        dest: Hop,
        *,
        min_relays: int = 2,
        max_hops: int = 4,
        ttl: int = 8,
        exclude_ids: Optional[set[bytes]] = None,
    ) -> TunnelSession:
        tunnel_id = random_tunnel_id()
        e_s_priv, e_s_pub = generate_x25519_pair()
        route = build_route(
            self.node.identity.node_id,
            self.node.routing.all_contacts(),
            dest,
            min_relays=min_relays,
            max_hops=max_hops,
            ttl=ttl,
            tunnel_id=tunnel_id,
            exclude_ids=exclude_ids or set(),
        )
        validate_route(route)

        session = TunnelSession(
            tunnel_id=tunnel_id,
            route=route,
            e_s_priv=e_s_priv,
            e_s_pub=e_s_pub,
        )
        session.sm.transition("BUILD_STARTED", TunnelState.BUILDING,
                              f"relays={route.relay_count()}")

        path_ids = [h.node_id for h in route.full_path]
        partial = transcript_build_bytes(
            tunnel_id, [h.node_id for h in route.relays + (route.dest,)],
            e_s_pub,
        )
        sig = self.node.identity.sign(partial)
        payload = {
            "tunnel_id": tunnel_id.hex(),
            "relays": [self._hop_dict(h) for h in route.relays],
            "dest": self._hop_dict(route.dest),
            "e_s_pub": e_s_pub.hex(),
            "source_node_id": self.node.identity.node_id_hex,
            "source_pub": self.node.identity.public_key_bytes.hex(),
            "sig": sig.hex(),
            "ttl": ttl,
            "max_hops": max_hops,
            "sender": self.node._make_sender_info(),
        }

        first = route.relays[0]
        ack = await self.node.tunnel_send(
            first, FRAME_TYPE_TUNNEL_BUILD, payload,
        )
        if ack is None:
            session.sm.transition("BUILD_FAILED", TunnelState.DEAD,
                                  "нет ответа первого ретранслятора")
            raise TunnelError("Первый ретранслятор не ответил на BUILD")
        if ack.get("status") != "ok":
            session.sm.transition("BUILD_FAILED", TunnelState.DEAD,
                                  str(ack.get("reason", "")))
            raise TunnelError(f"Построение туннеля отклонено: {ack}")

        e_d_pub = bytes.fromhex(ack["e_d_pub"])
        dest_node_id = bytes.fromhex(ack["dest_node_id"])
        dest_pub = bytes.fromhex(ack["dest_pub"])
        import hashlib

        if hashlib.sha256(dest_pub).digest() != dest_node_id:
            session.sm.transition("BUILD_FAILED", TunnelState.DEAD,
                                  "dest_pub не соответствует dest_node_id")
            raise TunnelError("Получатель представил несоответствующий ключ")
        full = transcript_bytes(
            tunnel_id, path_ids, e_s_pub, e_d_pub,
        )
        sig_transcript = bytes.fromhex(ack["sig"])
        if not Identity.verify(dest_pub, sig_transcript, full):
            session.sm.transition("BUILD_FAILED", TunnelState.DEAD,
                                  "подпись транскрипта получателя невалидна")
            raise TunnelError("Подпись транскрипта получателя не прошла")

        shared = _x25519_shared(e_s_priv, e_d_pub)
        session.keys = derive_keys(shared, full)
        session.sm.transition("BUILD_COMPLETED", TunnelState.ACTIVE,
                              f"tunnel_id={tunnel_id.hex()[:8]}")
        self.sessions[tunnel_id] = session
        logger.info(
            "Туннель %s построен: %s",
            tunnel_id.hex()[:8],
            " -> ".join(h.address() for h in route.full_path),
        )
        return session

    async def send_message(
        self,
        session: TunnelSession,
        text: str,
        *,
        timeout: float = 10.0,
        _retried: bool = False,
    ) -> dict:
        if session.sm.state is not TunnelState.ACTIVE:
            raise TunnelError(
                f"Туннель не активен: {session.sm.state.value}"
            )

        counter = session.next_counter()
        message_id = os.urandom(MESSAGE_ID_SIZE)
        text_bytes = text.encode("utf-8")
        plaintext = (
            message_id + struct.pack(">H", len(text_bytes)) + text_bytes
        )
        nonce = nonce_from_counter(counter)
        ciphertext = aead_encrypt(
            session.keys.k_s2d, nonce, plaintext, session.tunnel_id,
        )
        payload = {
            "tunnel_id": session.tunnel_id.hex(),
            "counter": counter,
            "ciphertext": ciphertext.hex(),
            "ttl": session.route.ttl,
            "sender": self.node._make_sender_info(),
        }

        fut: asyncio.Future = asyncio.get_running_loop().create_future()
        session.pending_acks[message_id] = fut

        first = session.route.relays[0]
        resp: Optional[dict]
        try:
            resp = await self.node.tunnel_send(
                first, FRAME_TYPE_TUNNEL_DATA, payload, timeout=timeout,
            )
        except Exception as exc:
            logger.warning("Ошибка отправки DATA: %s", exc)
            resp = None

        if resp is None or resp.get("status") != "ok":
            session.pending_acks.pop(message_id, None)
            reason = resp.get("reason", "нет ответа") if resp else "нет ответа"
            failed_hop = (
                resp.get("failed_hop") if resp
                else session.route.relays[0].node_id_hex
            )
            return await self._handle_relay_failure(
                session, text, failed_hop, reason, timeout, _retried,
            )

        try:
            ack_status = await asyncio.wait_for(fut, timeout=timeout)
        except asyncio.TimeoutError:
            return await self._handle_relay_failure(
                session, text, None, "тайм-аут подтверждения", timeout,
                _retried,
            )
        finally:
            session.pending_acks.pop(message_id, None)

        record = {
            "message_id": message_id.hex(),
            "tunnel_id": session.tunnel_id.hex(),
            "text": text,
            "ack_status": ack_status,
            "delivered_at": time.time(),
            "counter": counter,
        }
        session.history.append(record)
        if len(session.history) > MAX_HISTORY_ENTRIES:
            session.history = session.history[-MAX_HISTORY_ENTRIES:]
        session.sm.transition(
            "MESSAGE_DELIVERED", TunnelState.ACTIVE,
            f"message_id={message_id.hex()[:8]}",
        )
        return record

    async def _handle_relay_failure(
        self,
        session: TunnelSession,
        text: str,
        failed_hop: Optional[str],
        reason: str,
        timeout: float,
        retried: bool,
    ) -> dict:
        session.sm.transition("RELAY_FAILED", TunnelState.DEGRADED, reason)
        if failed_hop:
            try:
                session.failed_relay_ids.add(bytes.fromhex(failed_hop))
            except ValueError:
                pass
        if retried:
            session.sm.transition("REBUILD_EXHAUSTED", TunnelState.DEAD,
                                  "повторное построение не помогло")
            raise TunnelError(
                f"Доставка не удалась после перестроения: {reason}"
            )

        logger.info(
            "Туннель %s деградировал (%s), строим новый маршрут",
            session.tunnel_id.hex()[:8], reason,
        )
        new_session = await self.build_tunnel(
            session.route.dest,
            min_relays=2,
            max_hops=session.route.max_hops,
            ttl=session.route.ttl,
            exclude_ids=session.failed_relay_ids,
        )
        session.sm.transition("REPLACED", TunnelState.DEAD,
                              f"новый туннель {new_session.tunnel_id.hex()[:8]}")
        return await self.send_message(
            new_session, text, timeout=timeout, _retried=True,
        )

    async def on_build(self, payload: dict) -> dict:
        try:
            self._verify_source(payload)
        except TunnelError as exc:
            return {"status": "error", "reason": f"auth: {exc}"}

        tunnel_id = bytes.fromhex(payload["tunnel_id"])
        relays = [self._hop_from_dict(h) for h in payload["relays"]]
        dest = self._hop_from_dict(payload["dest"])
        e_s_pub = bytes.fromhex(payload["e_s_pub"])
        my_id = self.node.identity.node_id

        idx = next(
            (i for i, h in enumerate(relays) if h.node_id == my_id), None
        )
        if idx is None and dest.node_id != my_id:
            return {
                "status": "error",
                "reason": "узел не участвует в маршруте",
            }

        sender_info = payload.get("sender") or {}
        initiator = Hop(
            node_id=bytes.fromhex(sender_info.get("node_id", "00" * 32)),
            host=sender_info.get("host", ""),
            port=int(sender_info.get("port", 0)),
        )

        if idx is not None:
            next_hop = relays[idx + 1] if idx + 1 < len(relays) else dest
            prev_hop = relays[idx - 1] if idx > 0 else initiator
            rs = RelayState(
                tunnel_id=tunnel_id,
                role="relay",
                initiator=initiator,
                prev=prev_hop,
                next_hop=next_hop,
                full_path=tuple(relays) + (dest,),
                e_s_pub=e_s_pub,
            )
            rs.sm.transition("BUILD_RECEIVED", TunnelState.BUILDING,
                             f"next={next_hop.address()}")
            self.relays[tunnel_id] = rs

            resp = await self.node.tunnel_send(
                next_hop, FRAME_TYPE_TUNNEL_BUILD, payload,
            )
            if resp is None or resp.get("status") != "ok":
                reason = resp.get("reason", "нет ответа") if resp else "нет ответа"
                rs.sm.transition("BUILD_FAILED", TunnelState.DEAD, reason)
                del self.relays[tunnel_id]
                return {
                    "status": "error",
                    "reason": f"downstream: {reason}",
                    "failed_hop": next_hop.node_id_hex,
                }
            rs.sm.transition("BUILD_CONFIRMED", TunnelState.ACTIVE,
                             "downstream подтвердил")
            return resp  

        path_ids = [h.node_id for h in relays] + [dest.node_id]
        e_d_priv, e_d_pub = generate_x25519_pair()
        full = transcript_bytes(tunnel_id, path_ids, e_s_pub, e_d_pub)
        sig = self.node.identity.sign(full)
        rs = RelayState(
            tunnel_id=tunnel_id,
            role="dest",
            initiator=initiator,
            prev=relays[-1] if relays else initiator,
            next_hop=Hop(my_id, self.node.config.host, self.node.config.port),
            full_path=tuple(relays) + (dest,),
            e_s_pub=e_s_pub,
        )
        from p2p.tunnel.crypto import derive_keys as _dk

        shared = _x25519_shared(e_d_priv, e_s_pub)
        rs.keys = _dk(shared, full)
        rs.sm.transition("BUILD_CONFIRMED", TunnelState.ACTIVE,
                         "получатель согласен")
        self.relays[tunnel_id] = rs
        return {
            "status": "ok",
            "tunnel_id": tunnel_id.hex(),
            "e_d_pub": e_d_pub.hex(),
            "dest_node_id": my_id.hex(),
            "dest_pub": self.node.identity.public_key_bytes.hex(),
            "sig": sig.hex(),
        }

    async def on_data(self, payload: dict) -> dict:
        tunnel_id = bytes.fromhex(payload["tunnel_id"])
        rs = self.relays.get(tunnel_id)
        if rs is None:
            return {"status": "error", "reason": "неизвестный туннель"}

        if rs.role == "relay":
            ttl = int(payload.get("ttl", 0))
            if ttl <= 1:
                rs.sm.transition("TTL_EXCEEDED", TunnelState.DEAD,
                                 f"ttl={ttl}")
                return {"status": "error", "reason": "TTL исчерпан"}
            forwarded = dict(payload)
            forwarded["ttl"] = ttl - 1
            resp = await self.node.tunnel_send(
                rs.next_hop, FRAME_TYPE_TUNNEL_DATA, forwarded,
            )
            if resp is None:
                rs.sm.transition("RELAY_FAILED", TunnelState.DEAD,
                                 "следующий хоп недоступен")
                return {
                    "status": "error",
                    "reason": "следующий хоп недоступен",
                    "failed_hop": rs.next_hop.node_id_hex,
                }
            if resp.get("status") != "ok":
                rs.sm.transition("RELAY_FAILED", TunnelState.DEAD,
                                 str(resp.get("reason", "")))
                return {
                    "status": "error",
                    "reason": resp.get("reason", "ошибка ниже по пути"),
                    "failed_hop": resp.get("failed_hop")
                    or rs.next_hop.node_id_hex,
                }
            return {"status": "ok"}
        try:
            counter = int(payload["counter"])
            ciphertext = bytes.fromhex(payload["ciphertext"])
            nonce = nonce_from_counter(counter)
            plaintext = aead_decrypt(
                rs.keys.k_s2d, nonce, ciphertext, tunnel_id,
            )
        except (TunnelCryptoError, KeyError, ValueError) as exc:
            return {"status": "error", "reason": f"crypto: {exc}"}

        if len(plaintext) < MESSAGE_ID_SIZE + 2:
            return {"status": "error", "reason": "короткий plaintext"}
        message_id = plaintext[:MESSAGE_ID_SIZE]
        text_len = struct.unpack(">H", plaintext[MESSAGE_ID_SIZE:
                                                       MESSAGE_ID_SIZE + 2])[0]
        text = plaintext[MESSAGE_ID_SIZE + 2:
                         MESSAGE_ID_SIZE + 2 + text_len].decode("utf-8",
                                                                "replace")
        if counter <= rs.counter_high:
            rs.sm.transition("REPLAY_REJECTED", TunnelState.ACTIVE,
                             f"counter={counter} <= {rs.counter_high}")
            return {"status": "error", "reason": "replay counter"}
        rs.counter_high = counter
        duplicate = message_id in self._seen_message_ids
        if not duplicate:
            self._seen_message_ids[message_id] = None
            while len(self._seen_message_ids) > MAX_DEDUP_ENTRIES:
                self._seen_message_ids.popitem(last=False)
        ack_payload = {
            "tunnel_id": tunnel_id.hex(),
            "message_id": message_id.hex(),
            "status": "duplicate" if duplicate else "delivered",
            "sender": self.node._make_sender_info(),
        }
        await self.node.tunnel_send(
            rs.prev, FRAME_TYPE_TUNNEL_DATA_ACK, ack_payload,
        )

        if not duplicate:
            self.node._on_tunnel_message(message_id.hex(), text, rs)
            logger.info(
                "Получатель: сообщение %s доставлено (%d байт текста)",
                message_id.hex()[:8], len(text),
            )
        return {"status": "ok"}

    async def on_data_ack(self, payload: dict) -> dict:
        tunnel_id = bytes.fromhex(payload["tunnel_id"])
        session = self.sessions.get(tunnel_id)
        if session is not None:
            message_id = bytes.fromhex(payload["message_id"])
            fut = session.pending_acks.get(message_id)
            if fut is not None and not fut.done():
                fut.set_result(payload.get("status", "delivered"))
            return {"status": "ok"}

        rs = self.relays.get(tunnel_id)
        if rs is None:
            return {"status": "error", "reason": "неизвестный туннель"}
        target = rs.prev if rs.prev is not None else rs.initiator
        resp = await self.node.tunnel_send(
            target, FRAME_TYPE_TUNNEL_DATA_ACK, payload,
        )
        if resp is None:
            return {"status": "error", "reason": "предыдущий хоп недоступен"}
        return {"status": "ok"}

    async def on_relay_ack(self, payload: dict) -> dict:
        return {"status": "ok"}

    async def on_build_error(self, payload: dict) -> dict:
        return {"status": "error", "reason": payload.get("reason", "")}

    async def on_tunnel_error(self, payload: dict) -> dict:
        tunnel_id = bytes.fromhex(payload.get("tunnel_id", "00" * 16))
        rs = self.relays.get(tunnel_id)
        if rs is not None:
            rs.sm.transition("ERROR_RECEIVED", TunnelState.DEAD,
                             str(payload.get("reason", "")))
        session = self.sessions.get(tunnel_id)
        if session is not None:
            session.sm.transition("ERROR_RECEIVED", TunnelState.DEGRADED,
                                  str(payload.get("reason", "")))
        return {"status": "ok"}

    async def on_close(self, payload: dict) -> dict:
        tunnel_id = bytes.fromhex(payload.get("tunnel_id", "00" * 16))
        rs = self.relays.pop(tunnel_id, None)
        if rs is not None:
            rs.sm.transition("CLOSED", TunnelState.DEAD, "")
        self.sessions.pop(tunnel_id, None)
        return {"status": "ok"}

    async def close_tunnel(self, session: TunnelSession) -> None:
        session.sm.transition("CLOSE_STARTED", TunnelState.CLOSING, "")
        first = session.route.relays[0]
        try:
            await self.node.tunnel_send(
                first, FRAME_TYPE_TUNNEL_CLOSE,
                {"tunnel_id": session.tunnel_id.hex()},
            )
        except Exception:
            pass
        session.sm.transition("CLOSED", TunnelState.DEAD, "")

    def get_session(self, tunnel_id: bytes) -> Optional[TunnelSession]:
        return self.sessions.get(tunnel_id)

    def active_sessions(self) -> list[TunnelSession]:
        return [
            s for s in self.sessions.values()
            if s.sm.state is TunnelState.ACTIVE
        ]


def _x25519_shared(priv_raw: bytes, pub_raw: bytes) -> bytes:
    from p2p.tunnel.crypto import x25519_shared_secret

    return x25519_shared_secret(priv_raw, pub_raw)
