from __future__ import annotations
import asyncio
import json
import logging
import time
from pathlib import Path
from typing import Optional
from p2p.config import NodeConfig
from p2p.dht.alias import AliasError, AliasRecord, alias_dht_key, validate_alias
from p2p.dht.lookup import IterativeLookup
from p2p.dht.record import NodeRecord
from p2p.dht.routing import Contact, RoutingTable
from p2p.dht.validation import ValidationError, validate_record
from p2p.dht.xor import bucket_index
from p2p.identity.identity import Identity, load_or_create_identity
from p2p.protocol.frame import (
    FRAME_TYPE_DATA,
    FRAME_TYPE_FIND_NODE,
    FRAME_TYPE_FIND_NODE_RESPONSE,
    FRAME_TYPE_FIND_VALUE,
    FRAME_TYPE_FIND_VALUE_RESPONSE,
    FRAME_TYPE_HELLO_ACK,
    FRAME_TYPE_PING,
    FRAME_TYPE_PONG,
    FRAME_TYPE_STORE,
    FRAME_TYPE_STORE_RESPONSE,
    FRAME_TYPE_TUNNEL_BUILD,
    FRAME_TYPE_TUNNEL_BUILD_ACK,
    FRAME_TYPE_TUNNEL_BUILD_ERROR,
    FRAME_TYPE_TUNNEL_CLOSE,
    FRAME_TYPE_TUNNEL_DATA,
    FRAME_TYPE_TUNNEL_DATA_ACK,
    FRAME_TYPE_TUNNEL_ERROR,
    FRAME_TYPE_TUNNEL_RELAY_ACK,
    FRAME_TYPE_FILE_CHUNK,
    FRAME_TYPE_FILE_CHUNK_ACK,
    Frame,
    FrameHeader,
    PROTOCOL_VERSION,
)
from p2p.filetransfer import FileTransfer
from p2p.tunnel.route import Hop
from p2p.tunnel.tunnel import TunnelError, TunnelManager, TunnelSession
from p2p.transport.connection import connect_and_send, start_server

logger = logging.getLogger(__name__)


class Node:


    _KNOWN_TYPES = {
        1, 2, 3, 4, 16,
        FRAME_TYPE_PING, FRAME_TYPE_PONG,
        FRAME_TYPE_FIND_NODE, FRAME_TYPE_FIND_NODE_RESPONSE,
        FRAME_TYPE_STORE, FRAME_TYPE_STORE_RESPONSE,
        FRAME_TYPE_FIND_VALUE, FRAME_TYPE_FIND_VALUE_RESPONSE,
        FRAME_TYPE_TUNNEL_BUILD, FRAME_TYPE_TUNNEL_BUILD_ACK,
        FRAME_TYPE_TUNNEL_BUILD_ERROR, FRAME_TYPE_TUNNEL_DATA,
        FRAME_TYPE_TUNNEL_RELAY_ACK, FRAME_TYPE_TUNNEL_DATA_ACK,
        FRAME_TYPE_TUNNEL_ERROR, FRAME_TYPE_TUNNEL_CLOSE,
        FRAME_TYPE_FILE_CHUNK, FRAME_TYPE_FILE_CHUNK_ACK,
    }

    _TUNNEL_REPLY_TYPES = {
        FRAME_TYPE_TUNNEL_BUILD: FRAME_TYPE_TUNNEL_BUILD_ACK,
        FRAME_TYPE_TUNNEL_DATA: FRAME_TYPE_TUNNEL_RELAY_ACK,
        FRAME_TYPE_TUNNEL_DATA_ACK: FRAME_TYPE_TUNNEL_RELAY_ACK,
        FRAME_TYPE_TUNNEL_RELAY_ACK: FRAME_TYPE_TUNNEL_RELAY_ACK,
        FRAME_TYPE_TUNNEL_BUILD_ERROR: FRAME_TYPE_TUNNEL_RELAY_ACK,
        FRAME_TYPE_TUNNEL_ERROR: FRAME_TYPE_TUNNEL_RELAY_ACK,
        FRAME_TYPE_TUNNEL_CLOSE: FRAME_TYPE_TUNNEL_RELAY_ACK,
    }

    def __init__(self, config: NodeConfig) -> None:
        self.config = config
        self._server: Optional[asyncio.AbstractServer] = None
        self._next_request_id: int = 1
        self.identity: Identity = load_or_create_identity(config.state_dir)
        from p2p.identity.identity import create_certificate
        self.cert_path, self.key_path = create_certificate(
            self.identity, Path(config.state_dir) / "tls",
        )
        self.routing = RoutingTable(local_id=self.identity.node_id, k=config.k_bucket_size,)
        self.storage: dict[bytes, NodeRecord] = {}
        self.alias_storage: dict[bytes, AliasRecord] = {}
        self._maintenance_task: Optional[asyncio.Task] = None
        self._owned_records: dict[bytes, NodeRecord] = {}
        self.tunnel_manager = TunnelManager(self)
        self.tunnel_messages: list[dict] = []
        self.received_files: dict[bytes, bytes] = {}
        self.file_transfer = FileTransfer(self)
        logger.info("Узел %s: NodeID=%s", config.node_id, self.identity.node_id_hex)

    def next_request_id(self) -> int:
        rid = self._next_request_id
        self._next_request_id += 1
        return rid

    def _make_sender_info(self) -> dict:
        return {
            "node_id": self.identity.node_id_hex,
            "public_key": self.identity.public_key_bytes.hex(),
            "host": self.config.host,
            "port": self.config.port,
        }

    def _resolve_expected_node_id(self, host: str, port: int, node_id: bytes | None) -> bytes | None:
        if node_id is not None:
            return node_id
        for c in self.routing.all_contacts():
            if c.host == host and c.port == port:
                return c.node_id
        return None

    async def start(self) -> None:
        self._server = await start_server(
            host=self.config.host,
            port=self.config.port,
            on_frame=self._on_frame,
            max_frame_payload=self.config.max_frame_payload,
            connection_timeout=self.config.connection_timeout,
            tls_cert=self.cert_path,
            tls_key=self.key_path,
        )
        logger.info("Узел %s запущен на %s:%d", self.config.node_id, self.config.host, self.config.port)

    async def stop(self) -> None:
        await self.stop_maintenance()
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            logger.info("Узел %s остановлен", self.config.node_id)

    async def start_maintenance(self) -> None:
        self._maintenance_task = asyncio.create_task(self._maintenance_loop())
        logger.info("Узел %s: обслуживание запущено", self.config.node_id)

    async def stop_maintenance(self) -> None:
        if self._maintenance_task is not None:
            self._maintenance_task.cancel()
            try:
                await self._maintenance_task
            except asyncio.CancelledError:
                pass
            self._maintenance_task = None

    async def _maintenance_loop(self) -> None:
        interval = 5
        while True:
            try:
                await asyncio.sleep(interval)
                self._cleanup_expired()
                await self._republish_owned()
            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.warning("Узел %s: ошибка обслуживания: %s", self.config.node_id, exc)

    def _cleanup_expired(self) -> None:
        now = int(time.time())
        expired = [oid for oid, rec in self.storage.items() if rec.is_expired(now)]
        for oid in expired:
            del self.storage[oid]
            logger.info("Узел %s: очистка истёкшей записи %s", self.config.node_id, oid.hex()[:8])

    async def _republish_owned(self) -> None:
        if not self._owned_records:
            return
        for oid, record in list(self._owned_records.items()):
            if record.is_expired():
                del self._owned_records[oid]
                continue
            await self.store_replicated(record, r=3)

    async def _on_frame(self, frame: Frame, peer: tuple[str, int]) -> Frame | None:
        if frame.header.type not in self._KNOWN_TYPES:
            logger.warning("Узел %s: неизвестный тип %d", self.config.node_id, frame.header.type)
            return None

        try:
            payload = json.loads(frame.payload.decode("utf-8")) if frame.payload else {}
        except Exception:
            payload = {}

        sender = payload.get("sender")
        if sender:
            try:
                contact = Contact(
                    node_id=bytes.fromhex(sender["node_id"]),
                    public_key=bytes.fromhex(sender["public_key"]),
                    host=sender["host"],
                    port=sender["port"],
                )
                status, _ = self.routing.add_contact(contact)
                if status == "bad_key":
                    logger.warning("Узел %s: отклонён sender с неверным ключом", self.config.node_id)
            except Exception:
                pass

        if frame.header.type == FRAME_TYPE_PING:
            return self._handle_ping(frame, payload)
        elif frame.header.type == FRAME_TYPE_FIND_NODE:
            return self._handle_find_node(frame, payload)
        elif frame.header.type == FRAME_TYPE_DATA:
            return self._handle_data(frame, payload)
        elif frame.header.type == FRAME_TYPE_STORE:
            return self._handle_store(frame, payload)
        elif frame.header.type == FRAME_TYPE_FIND_VALUE:
            return self._handle_find_value(frame, payload)
        elif frame.header.type in self._TUNNEL_REPLY_TYPES:
            result = await self._dispatch_tunnel_frame(frame.header.type, payload)
            return self._make_response(
                frame, self._TUNNEL_REPLY_TYPES[frame.header.type], result,
            )
        elif frame.header.type == FRAME_TYPE_FILE_CHUNK:
            result = self.file_transfer.on_chunk(payload)
            return self._make_response(
                frame, FRAME_TYPE_FILE_CHUNK_ACK, result,
            )

        return None

    async def _dispatch_tunnel_frame(self, frame_type: int, payload: dict) -> dict:
        tm = self.tunnel_manager
        if frame_type == FRAME_TYPE_TUNNEL_BUILD:
            return await tm.on_build(payload)
        if frame_type == FRAME_TYPE_TUNNEL_DATA:
            return await tm.on_data(payload)
        if frame_type == FRAME_TYPE_TUNNEL_DATA_ACK:
            return await tm.on_data_ack(payload)
        if frame_type == FRAME_TYPE_TUNNEL_RELAY_ACK:
            return await tm.on_relay_ack(payload)
        if frame_type == FRAME_TYPE_TUNNEL_BUILD_ERROR:
            return await tm.on_build_error(payload)
        if frame_type == FRAME_TYPE_TUNNEL_ERROR:
            return await tm.on_tunnel_error(payload)
        if frame_type == FRAME_TYPE_TUNNEL_CLOSE:
            return await tm.on_close(payload)
        return {"status": "error", "reason": "неизвестный туннельный тип"}

    def _on_tunnel_message(
        self, message_id_hex: str, text: str, relay_state
    ) -> None:
        record = {
            "message_id": message_id_hex,
            "text": text,
            "received_at": time.time(),
            "tunnel_id": relay_state.tunnel_id.hex(),
        }
        self.tunnel_messages.append(record)
        logger.info(
            "Узел %s: туннельное сообщение %s: %r",
            self.config.node_id, message_id_hex[:8], text[:120],
        )

    def _handle_ping(self, frame: Frame, payload: dict) -> Frame:
        return self._make_response(frame, FRAME_TYPE_PONG, {"type": "PONG"})

    def _handle_find_node(self, frame: Frame, payload: dict) -> Frame:
        target_hex = payload.get("target_id")
        limit = payload.get("limit", 8)
        target_id = bytes.fromhex(target_hex) if target_hex else b"\x00" * 32

        closest = self.routing.closest(target_id, limit=limit)
        contacts = [
            {"node_id": c.node_id_hex, "public_key": c.public_key.hex(), "host": c.host, "port": c.port}
            for c in closest
        ]
        return self._make_response(frame, FRAME_TYPE_FIND_NODE_RESPONSE, {"contacts": contacts})

    def _handle_data(self, frame: Frame, payload: dict) -> Frame:
        text = payload.get("text", "")
        return self._make_response(frame, FRAME_TYPE_HELLO_ACK, {"text": f"ACK from {self.config.node_id}: {text}"})

    def _handle_store(self, frame: Frame, payload: dict) -> Frame:
        kind = payload.get("kind", "node")
        record_dict = payload.get("record")
        if not record_dict:
            return self._make_response(frame, FRAME_TYPE_STORE_RESPONSE, {"status": "error", "reason": "no record"})

        if kind == "node":
            try:
                record = NodeRecord.from_dict(record_dict)
                existing = self.storage.get(record.owner_id)
                validate_record(record, existing=existing)
                self.storage[record.owner_id] = record
                return self._make_response(frame, FRAME_TYPE_STORE_RESPONSE, {"status": "ok"})
            except ValidationError as exc:
                return self._make_response(frame, FRAME_TYPE_STORE_RESPONSE, {"status": "rejected", "reason": str(exc)})

        elif kind == "alias":
            try:
                record = AliasRecord.from_dict(record_dict)
                alias_key = alias_dht_key(record.alias)
                existing = self.alias_storage.get(alias_key)
                validate_alias(record, existing=existing)
                self.alias_storage[alias_key] = record
                logger.info("Узел %s: сохранён псевдоним %s", self.config.node_id, record.alias)
                return self._make_response(frame, FRAME_TYPE_STORE_RESPONSE, {"status": "ok"})
            except AliasError as exc:
                logger.warning("Узел %s: псевдоним отклонён: %s", self.config.node_id, exc)
                return self._make_response(frame, FRAME_TYPE_STORE_RESPONSE, {"status": "rejected", "reason": str(exc)})

        return self._make_response(frame, FRAME_TYPE_STORE_RESPONSE, {"status": "error", "reason": "unknown kind"})

    def _handle_find_value(self, frame: Frame, payload: dict) -> Frame:
        kind = payload.get("kind", "node")

        if kind == "alias":
            alias_name = payload.get("alias")
            if not alias_name:
                return self._make_response(frame, FRAME_TYPE_FIND_VALUE_RESPONSE, {"status": "error", "reason": "no alias"})
            try:
                alias_key = alias_dht_key(alias_name)
                record = self.alias_storage.get(alias_key)
                if record:
                    return self._make_response(frame, FRAME_TYPE_FIND_VALUE_RESPONSE, {"status": "found", "record": record.to_dict()})
            except AliasError:
                pass
            return self._make_response(frame, FRAME_TYPE_FIND_VALUE_RESPONSE, {"status": "not_found"})

        owner_hex = payload.get("owner_id")
        if not owner_hex:
            return self._make_response(frame, FRAME_TYPE_FIND_VALUE_RESPONSE, {"status": "error", "reason": "no owner_id"})

        owner_id = bytes.fromhex(owner_hex)
        record = self.storage.get(owner_id)
        if record is not None:
            if record.is_expired():
                del self.storage[owner_id]
            else:
                return self._make_response(frame, FRAME_TYPE_FIND_VALUE_RESPONSE, {"status": "found", "record": record.to_dict()})

        closest = self.routing.closest(owner_id, limit=8)
        contacts = [
            {"node_id": c.node_id_hex, "public_key": c.public_key.hex(), "host": c.host, "port": c.port}
            for c in closest
        ]
        return self._make_response(frame, FRAME_TYPE_FIND_VALUE_RESPONSE, {"status": "not_found", "contacts": contacts})

    def _make_response(self, req_frame: Frame, resp_type: int, payload_dict: dict) -> Frame:
        payload_bytes = json.dumps(payload_dict).encode("utf-8")
        header = FrameHeader(
            version=PROTOCOL_VERSION,
            type=resp_type,
            flags=0,
            request_id=req_frame.header.request_id,
            payload_length=len(payload_bytes),
        )
        return Frame(header=header, payload=payload_bytes)

    async def ping(self, host: str, port: int, node_id: bytes | None = None) -> bool:
        rid = self.next_request_id()
        payload = json.dumps({"type": "PING", "sender": self._make_sender_info()}).encode("utf-8")
        frame = Frame(header=FrameHeader(PROTOCOL_VERSION, FRAME_TYPE_PING, 0, rid, len(payload)), payload=payload)
        resp = await connect_and_send(
            host, port, frame,
            max_frame_payload=self.config.max_frame_payload,
            connection_timeout=self.config.connection_timeout,
            expected_request_id=rid,
            tls_cert=self.cert_path,
            tls_key=self.key_path,
            expected_node_id=self._resolve_expected_node_id(host, port, node_id),
        )
        if resp is None:
            logger.warning("Узел %s: PING не получил ответ (resp=None)", self.config.node_id)
            return False
        if resp.header.type != FRAME_TYPE_PONG:
            logger.warning("Узел %s: PING получил не PONG (type=%d)", self.config.node_id, resp.header.type)
            return False
        logger.info("Узел %s: PING успешен", self.config.node_id)
        return True

    async def find_node(self, host: str, port: int, target_id: bytes, limit: int = 8, node_id: bytes | None = None) -> list[dict]:
        rid = self.next_request_id()
        payload = json.dumps({"target_id": target_id.hex(), "limit": limit, "sender": self._make_sender_info()}).encode("utf-8")
        frame = Frame(header=FrameHeader(PROTOCOL_VERSION, FRAME_TYPE_FIND_NODE, 0, rid, len(payload)), payload=payload)
        resp = await connect_and_send(host, port, frame, max_frame_payload=self.config.max_frame_payload, connection_timeout=self.config.connection_timeout, expected_request_id=rid, tls_cert=self.cert_path, tls_key=self.key_path, expected_node_id=self._resolve_expected_node_id(host, port, node_id))
        if resp and resp.header.type == FRAME_TYPE_FIND_NODE_RESPONSE:
            return json.loads(resp.payload.decode("utf-8")).get("contacts", [])
        return []

    async def send_data(self, host: str, port: int, text: str, node_id: bytes | None = None) -> Optional[str]:
        rid = self.next_request_id()
        payload = json.dumps({"text": text, "sender": self._make_sender_info()}).encode("utf-8")
        frame = Frame(header=FrameHeader(PROTOCOL_VERSION, FRAME_TYPE_DATA, 0, rid, len(payload)), payload=payload)
        resp = await connect_and_send(host, port, frame, max_frame_payload=self.config.max_frame_payload, connection_timeout=self.config.connection_timeout, expected_request_id=rid, tls_cert=self.cert_path, tls_key=self.key_path, expected_node_id=self._resolve_expected_node_id(host, port, node_id))
        if resp:
            return json.loads(resp.payload.decode("utf-8")).get("text")
        return None

    async def store_record(self, host: str, port: int, record: NodeRecord, node_id: bytes | None = None) -> bool:
        rid = self.next_request_id()
        payload = json.dumps({"kind": "node", "record": record.to_dict(), "sender": self._make_sender_info()}).encode("utf-8")
        frame = Frame(header=FrameHeader(PROTOCOL_VERSION, FRAME_TYPE_STORE, 0, rid, len(payload)), payload=payload)
        resp = await connect_and_send(host, port, frame, max_frame_payload=self.config.max_frame_payload, connection_timeout=self.config.connection_timeout, expected_request_id=rid, tls_cert=self.cert_path, tls_key=self.key_path, expected_node_id=self._resolve_expected_node_id(host, port, node_id))
        if resp and resp.header.type == FRAME_TYPE_STORE_RESPONSE:
            return json.loads(resp.payload.decode("utf-8")).get("status") == "ok"
        return False

    async def find_value(self, host: str, port: int, owner_id: bytes, node_id: bytes | None = None) -> dict:
        rid = self.next_request_id()
        payload = json.dumps({"kind": "node", "owner_id": owner_id.hex(), "sender": self._make_sender_info()}).encode("utf-8")
        frame = Frame(header=FrameHeader(PROTOCOL_VERSION, FRAME_TYPE_FIND_VALUE, 0, rid, len(payload)), payload=payload)
        resp = await connect_and_send(host, port, frame, max_frame_payload=self.config.max_frame_payload, connection_timeout=self.config.connection_timeout, expected_request_id=rid, tls_cert=self.cert_path, tls_key=self.key_path, expected_node_id=self._resolve_expected_node_id(host, port, node_id))
        if resp and resp.header.type == FRAME_TYPE_FIND_VALUE_RESPONSE:
            return json.loads(resp.payload.decode("utf-8"))
        return {"status": "error"}

    async def store_alias(self, host: str, port: int, alias: AliasRecord, node_id: bytes | None = None) -> bool:
        rid = self.next_request_id()
        payload = json.dumps({"kind": "alias", "record": alias.to_dict(), "sender": self._make_sender_info()}).encode("utf-8")
        frame = Frame(header=FrameHeader(PROTOCOL_VERSION, FRAME_TYPE_STORE, 0, rid, len(payload)), payload=payload)
        resp = await connect_and_send(host, port, frame, max_frame_payload=self.config.max_frame_payload, connection_timeout=self.config.connection_timeout, expected_request_id=rid, tls_cert=self.cert_path, tls_key=self.key_path, expected_node_id=self._resolve_expected_node_id(host, port, node_id))
        if resp and resp.header.type == FRAME_TYPE_STORE_RESPONSE:
            return json.loads(resp.payload.decode("utf-8")).get("status") == "ok"
        return False

    async def find_alias(self, host: str, port: int, alias_name: str, node_id: bytes | None = None) -> dict | None:
        rid = self.next_request_id()
        payload = json.dumps({"kind": "alias", "alias": alias_name, "sender": self._make_sender_info()}).encode("utf-8")
        frame = Frame(header=FrameHeader(PROTOCOL_VERSION, FRAME_TYPE_FIND_VALUE, 0, rid, len(payload)), payload=payload)
        resp = await connect_and_send(host, port, frame, max_frame_payload=self.config.max_frame_payload, connection_timeout=self.config.connection_timeout, expected_request_id=rid, tls_cert=self.cert_path, tls_key=self.key_path, expected_node_id=self._resolve_expected_node_id(host, port, node_id))
        if resp and resp.header.type == FRAME_TYPE_FIND_VALUE_RESPONSE:
            data = json.loads(resp.payload.decode("utf-8"))
            if data.get("status") == "found":
                return data["record"]
        return None

    async def store_replicated(self, record: NodeRecord, r: int = 3) -> int:
        owner_id = record.owner_id
        closest = self.routing.closest(owner_id, limit=r)
        if not closest:
            return 0
        results = await asyncio.gather(
            *[self.store_record(c.host, c.port, record, node_id=c.node_id) for c in closest],
            return_exceptions=True,
        )
        ok_count = sum(1 for res in results if res is True)
        return ok_count

    async def find_value_replicated(self, owner_id: bytes, r: int = 3) -> dict | None:
        bootstrap = self.routing.all_contacts()
        if not bootstrap:
            return None
        lookup = IterativeLookup(
            self, owner_id,
            alpha=self.config.alpha,
            k=self.config.lookup_k,
        )
        closest = await lookup.run(bootstrap)
        for c in closest[:r]:
            try:
                result = await self.find_value(c.host, c.port, owner_id, node_id=c.node_id)
                if result.get("status") == "found":
                    return result["record"]
            except Exception:
                continue
        return None

    async def add_contact(self, contact: Contact) -> str:
        status, lru = self.routing.add_contact(contact)
        if status == "full":
            assert lru is not None
            alive = await self.ping(lru.host, lru.port, node_id=lru.node_id)
            if alive:
                return "rejected"
            else:
                idx = bucket_index(self.identity.node_id, lru.node_id)
                bucket = self.routing._bucket(idx)
                bucket.replace_lru(contact)
                return "replaced"
        return status

    async def tunnel_send(
        self,
        hop: Hop,
        frame_type: int,
        payload_dict: dict,
        *,
        timeout: float | None = None,
    ) -> Optional[dict]:
        rid = self.next_request_id()
        payload = json.dumps(payload_dict).encode("utf-8")
        frame = Frame(
            header=FrameHeader(
                PROTOCOL_VERSION, frame_type, 0, rid, len(payload),
            ),
            payload=payload,
        )
        resp = await connect_and_send(
            hop.host, hop.port, frame,
            max_frame_payload=self.config.max_frame_payload,
            connection_timeout=timeout or self.config.connection_timeout,
            expected_request_id=rid,
            tls_cert=self.cert_path,
            tls_key=self.key_path,
            expected_node_id=hop.node_id,
        )
        if resp is None:
            return None
        try:
            return json.loads(resp.payload.decode("utf-8"))
        except Exception:
            return {"status": "error", "reason": "некорректный JSON в ответе"}

    async def tunnel_build(
        self, dest: Hop, **kwargs
    ) -> TunnelSession:
        return await self.tunnel_manager.build_tunnel(dest, **kwargs)

    async def tunnel_send_message(
        self, text: str, *, timeout: float = 10.0
    ) -> dict:
        sessions = self.tunnel_manager.active_sessions()
        if not sessions:
            raise TunnelError("Нет активных туннелей")
        return await self.tunnel_manager.send_message(
            sessions[0], text, timeout=timeout,
        )

    async def tunnel_send_via(
        self, session: TunnelSession, text: str, *, timeout: float = 10.0
    ) -> dict:
        return await self.tunnel_manager.send_message(
            session, text, timeout=timeout,
        )

    async def tunnel_close(self, session: TunnelSession) -> None:
        await self.tunnel_manager.close_tunnel(session)

    async def file_send(
        self,
        dest_hop: Hop,
        frame_type: int,
        payload_dict: dict,
        *,
        timeout: float | None = None,
    ) -> Optional[dict]:
        rid = self.next_request_id()
        payload = json.dumps(payload_dict).encode("utf-8")
        frame = Frame(
            header=FrameHeader(
                PROTOCOL_VERSION, frame_type, 0, rid, len(payload),
            ),
            payload=payload,
        )
        resp = await connect_and_send(
            dest_hop.host, dest_hop.port, frame,
            max_frame_payload=self.config.max_frame_payload,
            connection_timeout=timeout or self.config.connection_timeout,
            expected_request_id=rid,
            tls_cert=self.cert_path,
            tls_key=self.key_path,
            expected_node_id=dest_hop.node_id,
        )
        if resp is None:
            return None
        try:
            return json.loads(resp.payload.decode("utf-8"))
        except Exception:
            return {"status": "error", "reason": "некорректный JSON в ответе"}

    async def send_file(
        self,
        dest_hop: Hop,
        data: bytes,
        name: str,
        *,
        block_size: int = 65536,
        netem=None,
        timeout: float = 10.0,
    ) -> dict:
        return await self.file_transfer.send_file(
            dest_hop, data, name,
            block_size=block_size, netem=netem, timeout=timeout,
        )

    def tunnel_hop(self, node: "Node") -> Hop:
        return Hop(
            node_id=node.identity.node_id,
            host=node.config.host,
            port=node.config.port,
        )
