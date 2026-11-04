from __future__ import annotations
import asyncio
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
    FRAME_TYPE_HELLO_ACK,
    FRAME_TYPE_PING,
    FRAME_TYPE_PONG,
    Frame,
    FrameHeader,
    PROTOCOL_VERSION,
)
from p2p.transport.connection import connect_and_send, start_server

logger = logging.getLogger(__name__)

class Node:

    _KNOWN_TYPES = {
        1, 2, 3, 4, 16,
        FRAME_TYPE_PING, FRAME_TYPE_PONG,
        FRAME_TYPE_FIND_NODE, FRAME_TYPE_FIND_NODE_RESPONSE,
    }

    def __init__(self, config: NodeConfig) -> None:
        self.config = config
        self._server: Optional[asyncio.AbstractServer] = None
        self._next_request_id: int = 1
        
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
