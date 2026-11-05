from __future__ import annotations
import asyncio
import time
import json
import logging
from p2p.dht.xor import bucket_index
from typing import Optional
from p2p.config import NodeConfig
from p2p.dht.routing import Contact, RoutingTable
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
    Frame,
    FrameHeader,
    PROTOCOL_VERSION,
)
from p2p.transport.connection import connect_and_send, start_server
from p2p.dht.record import NodeRecord
from p2p.dht.validation import ValidationError, validate_record


logger = logging.getLogger(__name__)

class Node:

    _KNOWN_TYPES = {
        1, 2, 3, 4, 16,
        FRAME_TYPE_PING, FRAME_TYPE_PONG,
        FRAME_TYPE_FIND_NODE, FRAME_TYPE_FIND_NODE_RESPONSE,
        FRAME_TYPE_STORE, FRAME_TYPE_STORE_RESPONSE,
        FRAME_TYPE_FIND_VALUE, FRAME_TYPE_FIND_VALUE_RESPONSE,
    }

    def __init__(self, config: NodeConfig) -> None:
        self.config = config
        self._server: Optional[asyncio.AbstractServer] = None
        self._next_request_id: int = 1
        self.storage: dict[bytes, NodeRecord] = {}
        self._maintenance_task: Optional[asyncio.Task] = None
        self._owned_records: dict[bytes, NodeRecord] = {}
        
        self.identity: Identity = load_or_create_identity(config.state_dir)
        self.routing = RoutingTable(local_id=self.identity.node_id, k=8)
        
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

    async def start(self) -> None:
        self._server = await start_server(
            host=self.config.host,
            port=self.config.port,
            on_frame=self._on_frame,
            max_frame_payload=self.config.max_frame_payload,
            connection_timeout=self.config.connection_timeout,
        )
        logger.info("Узел %s запущен на %s:%d", self.config.node_id, self.config.host, self.config.port)

    async def stop(self) -> None:
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            await self.stop_maintenance()
            logger.info("Узел %s остановлен", self.config.node_id)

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
                    logger.warning("Узел %s: ОТКЛОНЁН sender с неверным ключом (NodeID=%s)", 
                                   self.config.node_id, sender["node_id"][:8])
                else:
                    logger.debug("Узел %s: добавлен sender %s (%s)", self.config.node_id, sender["node_id"][:8], status)
            except Exception as exc:
                logger.warning("Узел %s: ошибка добавления sender: %s", self.config.node_id, exc)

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
        
        return None

    def _handle_ping(self, frame: Frame, payload: dict) -> Frame:
        logger.info("Узел %s: получен PING", self.config.node_id)
        return self._make_response(frame, FRAME_TYPE_PONG, {"type": "PONG"})

    def _handle_find_node(self, frame: Frame, payload: dict) -> Frame:
        target_hex = payload.get("target_id")
        limit = payload.get("limit", 8)
        target_id = bytes.fromhex(target_hex) if target_hex else b"\x00"*32
        
        closest = self.routing.closest(target_id, limit=limit)
        contacts = [
            {
                "node_id": c.node_id_hex,
                "public_key": c.public_key.hex(),
                "host": c.host,
                "port": c.port,
            }
            for c in closest
        ]
        logger.info("Узел %s: FIND_NODE для %s, возвращение %d контактов", self.config.node_id, target_hex[:8], len(contacts))
        return self._make_response(frame, FRAME_TYPE_FIND_NODE_RESPONSE, {"contacts": contacts})

    def _handle_data(self, frame: Frame, payload: dict) -> Frame:
        text = payload.get("text", "")
        logger.info("Узел %s получил DATA: %r", self.config.node_id, text)
        return self._make_response(frame, FRAME_TYPE_HELLO_ACK, {"text": f"ACK from {self.config.node_id}: {text}"})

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

    async def ping(self, host: str, port: int) -> bool:
        rid = self.next_request_id()
        payload = json.dumps({"type": "PING", "sender": self._make_sender_info()}).encode("utf-8")
        frame = Frame(header=FrameHeader(PROTOCOL_VERSION, FRAME_TYPE_PING, 0, rid, len(payload)), payload=payload)
        
        resp = await connect_and_send(
            host, port, frame,
            max_frame_payload=self.config.max_frame_payload,
            connection_timeout=self.config.connection_timeout,
            expected_request_id=rid,
        )
        return resp is not None and resp.header.type == FRAME_TYPE_PONG

    async def find_node(self, host: str, port: int, target_id: bytes, limit: int = 8) -> list[dict]:
        rid = self.next_request_id()
        payload = json.dumps({
            "target_id": target_id.hex(),
            "limit": limit,
            "sender": self._make_sender_info(),
        }).encode("utf-8")
        frame = Frame(header=FrameHeader(PROTOCOL_VERSION, FRAME_TYPE_FIND_NODE, 0, rid, len(payload)), payload=payload)
        
        resp = await connect_and_send(
            host, port, frame,
            max_frame_payload=self.config.max_frame_payload,
            connection_timeout=self.config.connection_timeout,
            expected_request_id=rid,
        )
        if resp and resp.header.type == FRAME_TYPE_FIND_NODE_RESPONSE:
            return json.loads(resp.payload.decode("utf-8")).get("contacts", [])
        return []

    async def send_data(self, host: str, port: int, text: str) -> Optional[str]:
        rid = self.next_request_id()
        payload = json.dumps({"text": text, "sender": self._make_sender_info()}).encode("utf-8")
        frame = Frame(header=FrameHeader(PROTOCOL_VERSION, FRAME_TYPE_DATA, 0, rid, len(payload)), payload=payload)
        
        resp = await connect_and_send(
            host, port, frame,
            max_frame_payload=self.config.max_frame_payload,
            connection_timeout=self.config.connection_timeout,
            expected_request_id=rid,
        )
        if resp:
            return json.loads(resp.payload.decode("utf-8")).get("text")
        return None

    async def add_contact(self, contact: Contact) -> str:
        status, lru = self.routing.add_contact(contact)

        if status == "full":
            assert lru is not None
            logger.info(
                "Узел %s: bucket полон, PING LRU %s:%d",
                self.config.node_id, lru.host, lru.port,
            )
            alive = await self.ping(lru.host, lru.port)
            if alive:
                logger.info(
                    "Узел %s: LRU жив, новый контакт %s отклонён",
                    self.config.node_id, contact.node_id_hex[:8],
                )
                return "rejected"
            else:
                logger.warning(
                    "Узел %s: LRU мёртв, заменяем на %s",
                    self.config.node_id, contact.node_id_hex[:8],
                )
                idx = bucket_index(self.identity.node_id, contact.node_id)
                bucket = self.routing._bucket(idx)
                bucket.replace_lru(contact)
                return "replaced"

        return status

    def _handle_store(self, frame: Frame, payload: dict) -> Frame:
        record_dict = payload.get("record")
        if not record_dict:
            logger.warning("Узел %s: STORE без record", self.config.node_id)
            return self._make_response(
                frame, FRAME_TYPE_STORE_RESPONSE,
                {"status": "error", "reason": "no record"},
            )
        try:
            record = NodeRecord.from_dict(record_dict)
            existing = self.storage.get(record.owner_id)
            validate_record(record, existing=existing)
            self.storage[record.owner_id] = record
            logger.info(
                "Узел %s: сохранена запись %s (seq=%d)",
                self.config.node_id, record.owner_id.hex()[:8],
                record.sequence_number,
            )
            return self._make_response(
                frame, FRAME_TYPE_STORE_RESPONSE,
                {"status": "ok"},
            )
        except ValidationError as exc:
            logger.warning(
                "Узел %s: запись отклонена: %s",
                self.config.node_id, exc,
            )
            return self._make_response(
                frame, FRAME_TYPE_STORE_RESPONSE,
                {"status": "rejected", "reason": str(exc)},
            )

    def _handle_find_value(self, frame: Frame, payload: dict) -> Frame:
        owner_hex = payload.get("owner_id")
        if not owner_hex:
            return self._make_response(
                frame, FRAME_TYPE_FIND_VALUE_RESPONSE,
                {"status": "error", "reason": "no owner_id"},
            )
        owner_id = bytes.fromhex(owner_hex)
        record = self.storage.get(owner_id)
        if record is not None:
            if record.is_expired():
                logger.info(
                    "Узел %s: запись %s истекла",
                    self.config.node_id, owner_id.hex()[:8],
                )
                del self.storage[owner_id]
            else:
                return self._make_response(
                    frame, FRAME_TYPE_FIND_VALUE_RESPONSE,
                    {"status": "found", "record": record.to_dict()},
                )
        closest = self.routing.closest(owner_id, limit=8)
        contacts = [
            {
                "node_id": c.node_id_hex,
                "public_key": c.public_key.hex(),
                "host": c.host,
                "port": c.port,
            }
            for c in closest
        ]
        return self._make_response(
            frame, FRAME_TYPE_FIND_VALUE_RESPONSE,
            {"status": "not_found", "contacts": contacts},
        )

    async def store_record(self, host: str, port: int, record: NodeRecord) -> bool:
        rid = self.next_request_id()
        payload = json.dumps({
            "record": record.to_dict(),
            "sender": self._make_sender_info(),
        }).encode("utf-8")
        frame = Frame(
            header=FrameHeader(PROTOCOL_VERSION, FRAME_TYPE_STORE, 0, rid, len(payload)),
            payload=payload,
        )
        resp = await connect_and_send(
            host, port, frame,
            max_frame_payload=self.config.max_frame_payload,
            connection_timeout=self.config.connection_timeout,
            expected_request_id=rid,
        )
        if resp and resp.header.type == FRAME_TYPE_STORE_RESPONSE:
            data = json.loads(resp.payload.decode("utf-8"))
            return data.get("status") == "ok"
        return False

    async def find_value(self, host: str, port: int, owner_id: bytes) -> dict:
        rid = self.next_request_id()
        payload = json.dumps({
            "owner_id": owner_id.hex(),
            "sender": self._make_sender_info(),
        }).encode("utf-8")
        frame = Frame(
            header=FrameHeader(PROTOCOL_VERSION, FRAME_TYPE_FIND_VALUE, 0, rid, len(payload)),
            payload=payload,
        )
        resp = await connect_and_send(
            host, port, frame,
            max_frame_payload=self.config.max_frame_payload,
            connection_timeout=self.config.connection_timeout,
            expected_request_id=rid,
        )
        if resp and resp.header.type == FRAME_TYPE_FIND_VALUE_RESPONSE:
            return json.loads(resp.payload.decode("utf-8"))
        return {"status": "error"}

    async def store_replicated(
        self, record: NodeRecord, r: int = 3,
    ) -> int:
        owner_id = record.owner_id
        closest = self.routing.closest(owner_id, limit=r)
        if not closest:
            logger.warning("Узел %s: нет контактов для репликации", self.config.node_id)
            return 0

        logger.info(
            "Узел %s: репликация записи %s на %d узлов",
            self.config.node_id, owner_id.hex()[:8], len(closest),
        )
        for c in closest:
            logger.info(
                "  Хранитель: %s @ %s:%d",
                c.node_id_hex[:8], c.host, c.port,
            )

        results = await asyncio.gather(
            *[self.store_record(c.host, c.port, record) for c in closest],
            return_exceptions=True,
        )
        
        ok_count = 0
        for i, res in enumerate(results):
            if isinstance(res, Exception):
                logger.warning(
                    "Хранитель %s: ошибка %s",
                    closest[i].node_id_hex[:8], res,
                )
            elif res is True:
                ok_count += 1
            else:
                logger.warning(
                    "Хранитель %s: отказ",
                    closest[i].node_id_hex[:8],
                )
        logger.info(
            "Узел %s: репликация %s - %d/%d подтверждений",
            self.config.node_id, owner_id.hex()[:8], ok_count, len(closest),
        )
        return ok_count

    async def find_value_replicated(
        self, owner_id: bytes, r: int = 3,
    ) -> dict | None:
        from p2p.dht.lookup import IterativeLookup
        bootstrap = self.routing.all_contacts()
        if not bootstrap:
            logger.warning(
                "Узел %s: нет контактов для lookup", self.config.node_id,
            )
            return None

        lookup = IterativeLookup(self, owner_id)
        closest = await lookup.run(bootstrap)
        logger.info(
            "Узел %s: lookup для %s нашёл %d узлов (RPC=%d)",
            self.config.node_id, owner_id.hex()[:8],
            len(closest), lookup.rpc_count,
        )

        for c in closest[:r]:
            try:
                result = await self.find_value(c.host, c.port, owner_id)
                if result.get("status") == "found":
                    logger.info(
                        "Узел %s: запись %s найдена у %s",
                        self.config.node_id, owner_id.hex()[:8],
                        c.node_id_hex[:8],
                    )
                    return result["record"]
            except Exception as exc:
                logger.warning(
                    "Узел %s: ошибка FIND_VALUE к %s: %s",
                    self.config.node_id, c.node_id_hex[:8], exc,
                )
                continue
        return None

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
                logger.warning(
                    "Узел %s: ошибка обслуживания: %s",
                    self.config.node_id, exc,
                )

    def _cleanup_expired(self) -> None:
        now = int(time.time())
        expired = [
            owner_id for owner_id, rec in self.storage.items()
            if rec.is_expired(now)
        ]
        for owner_id in expired:
            del self.storage[owner_id]
            logger.info(
                "Узел %s: очистка истёкшей записи %s",
                self.config.node_id, owner_id.hex()[:8],
            )

    async def _republish_owned(self) -> None:
        if not self._owned_records:
            return
        for owner_id, record in list(self._owned_records.items()):
            if record.is_expired():
                del self._owned_records[owner_id]
                logger.info(
                    "Узел %s: запись %s истекла, переопубликование остановлено",
                    self.config.node_id, owner_id.hex()[:8],
                )
                continue
            ok = await self.store_replicated(record, r=3)
            logger.info(
                "Узел %s: переопубликована запись %s (%d/%d)",
                self.config.node_id, owner_id.hex()[:8], ok, 3,
            )
