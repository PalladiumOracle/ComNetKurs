from __future__ import annotations
import asyncio
import hashlib
import logging
import secrets
import ssl
from collections import OrderedDict
from dataclasses import replace as dc_replace  
from pathlib import Path
from typing import Awaitable, Callable
from cryptography import x509
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ed25519
from cryptography.x509.oid import ExtensionOID
from p2p.protocol.decoder import StreamDecoder
from p2p.protocol.frame import Frame

logger = logging.getLogger(__name__)
FrameHandler = Callable[[Frame, tuple[str, int]], Awaitable[Frame | None]]
_READ_CHUNK_SIZE = 4096
_NONCE_SHIFT = 32
_SEQ_MASK = (1 << 32) - 1


class ReplayGuard:

    def __init__(self, max_sessions: int = 10000) -> None:
        self._max_sessions = max_sessions
        self._sessions: OrderedDict[tuple[str, int], int] = OrderedDict()

    def check_and_register(
        self, peer_id: str, session_nonce: int, sequence: int
    ) -> bool:
        if session_nonce == 0:
            return False
        if sequence == 0 or sequence > _SEQ_MASK:
            return False
        key = (peer_id, session_nonce)
        last = self._sessions.get(key)
        if last is not None and sequence <= last:
            return False
        self._sessions[key] = sequence
        self._sessions.move_to_end(key)
        while len(self._sessions) > self._max_sessions:
            self._sessions.popitem(last=False)
        return True


_REPLAY_GUARD = ReplayGuard()


def _ca_path_for(cert_path: Path) -> Path:
    return Path(cert_path).parent / "ca_cert.pem"


def _server_context(cert_path: Path, key_path: Path) -> ssl.SSLContext:
    ctx = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
    ctx.minimum_version = ssl.TLSVersion.TLSv1_3
    ctx.maximum_version = ssl.TLSVersion.TLSv1_3
    ctx.load_cert_chain(certfile=cert_path, keyfile=key_path)
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_REQUIRED
    ca = _ca_path_for(cert_path)
    if ca.exists():
        ctx.load_verify_locations(cafile=str(ca))
    else:
        logger.warning("TLS: CA-сертификат не найден по пути %s", ca)
    return ctx


def _client_context(cert_path: Path, key_path: Path) -> ssl.SSLContext:
    ctx = ssl.create_default_context(ssl.Purpose.SERVER_AUTH)
    ctx.minimum_version = ssl.TLSVersion.TLSv1_3
    ctx.maximum_version = ssl.TLSVersion.TLSv1_3
    ctx.load_cert_chain(certfile=cert_path, keyfile=key_path)
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_REQUIRED
    ca = _ca_path_for(cert_path)
    if ca.exists():
        ctx.load_verify_locations(cafile=str(ca))
    else:
        logger.warning("TLS: CA-сертификат не найден по пути %s", ca)
    return ctx


def get_peer_node_id(ssl_object: ssl.SSLObject) -> bytes:
    der = ssl_object.getpeercert(binary_form=True)
    if not der:
        raise ValueError("Пир не представил сертификат")
    cert = x509.load_der_x509_certificate(der)
    pub = cert.public_key()
    raw = pub.public_bytes(
        encoding=serialization.Encoding.Raw,
        format=serialization.PublicFormat.Raw,
    )
    node_id = hashlib.sha256(raw).digest()
    san = cert.extensions.get_extension_for_oid(
        ExtensionOID.SUBJECT_ALTERNATIVE_NAME
    ).value
    san_hex = None
    for name in san.get_values_for_type(x509.DNSName):
        if name.startswith("node-"):
            san_hex = name[len("node-"):]
            break
    if san_hex is None or san_hex != node_id.hex():
        raise ValueError("SAN сертификата не соответствует его публичному ключу")
    return node_id


def _extract_node_id_from_cert(der_cert: bytes) -> str | None:
    try:
        cert = x509.load_der_x509_certificate(der_cert)
        try:
            san = cert.extensions.get_extension_for_oid(
                ExtensionOID.SUBJECT_ALTERNATIVE_NAME
            ).value
        except x509.ExtensionNotFound:
            return None
        for name in san:
            if isinstance(name, x509.DNSName):
                if name.value.startswith("node-"):
                    return name.value[5:]
        return None
    except Exception as exc:
        logger.warning("Ошибка парсинга сертификата: %s", exc)
        return None


def _norm_node_id(value: "str | bytes | None") -> str | None:
    if value is None:
        return None
    if isinstance(value, bytes):
        return value.hex()
    return value.lower()


async def start_server(
    host: str,
    port: int,
    on_frame: FrameHandler,
    *,
    max_frame_payload: int,
    connection_timeout: float = 30.0,
    tls_cert: Path | None = None,
    tls_key: Path | None = None,
) -> asyncio.AbstractServer:
    ctx = None
    if tls_cert is not None and tls_key is not None:
        ctx = _server_context(tls_cert, tls_key)
        logger.info("TLS включён (взаимная аутентификация по CA)")
    else:
        logger.info("TLS выключен (используется обычный TCP)")

    async def handle_client(
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        peer = writer.get_extra_info("peername")
        verified_peer_id: str | None = None
        logger.info("Соединение установлено: %s", peer)
        decoder = StreamDecoder(max_frame_payload=max_frame_payload)

        session_key = f"tcp:{peer[0]}:{peer[1]}" if peer else "tcp:unknown"
        try:
            while True:
                try:
                    data = await asyncio.wait_for(
                        reader.read(_READ_CHUNK_SIZE),
                        timeout=connection_timeout,
                    )
                except asyncio.TimeoutError:
                    logger.warning("Тайм-аут чтения от %s — закрываем", peer)
                    break
                if not data:
                    logger.info("Соединение закрыто (EOF): %s", peer)
                    break
                if ctx is not None and verified_peer_id is None:
                    ssl_object = writer.transport.get_extra_info("ssl_object")
                    try:
                        node_id_bytes = get_peer_node_id(ssl_object)
                    except Exception as exc:
                        logger.warning(
                            "TLS: клиент не прошёл проверку сертификата/NodeID: %s",
                            exc,
                        )
                        break
                    verified_peer_id = node_id_bytes.hex()
                    session_key = f"node:{verified_peer_id}"
                    logger.info("TLS handshake: клиент NodeID=%s", verified_peer_id)
                try:
                    frames = decoder.feed(data)
                except ValueError as exc:
                    logger.warning("Ошибка декодирования от %s: %s", peer, exc)
                    break
                for frame in frames:
                    session_nonce = frame.header.reserved >> _NONCE_SHIFT
                    sequence = frame.header.reserved & _SEQ_MASK
                    if not _REPLAY_GUARD.check_and_register(
                        session_key, session_nonce, sequence
                    ):
                        logger.warning(
                            "Replay: повтор кадра от %s "
                            "(nonce=%d, seq=%d) — соединение разорвано",
                            peer, session_nonce, sequence,
                        )
                        break
                    try:
                        response = await on_frame(frame, peer)
                    except Exception as exc:
                        logger.exception("Ошибка в обработчике кадра от %s: %s", peer, exc)
                        continue
                    if response is not None:
                        writer.write(response.encode())
                        await writer.drain()
        except Exception as exc:
            logger.exception("Ошибка при обработке клиента %s: %s", peer, exc)
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass
            logger.info("Соединение с %s закрыто", peer)

    server = await asyncio.start_server(
        handle_client, host, port, ssl=ctx,
    )
    logger.info("Сервер запущен на %s:%d", host, port)
    return server


async def connect_and_send(
    host: str,
    port: int,
    frame: Frame,
    *,
    max_frame_payload: int,
    connection_timeout: float = 30.0,
    expected_request_id: int | None = None,
    tls_cert: Path | None = None,
    tls_key: Path | None = None,
    expected_node_id: "str | bytes | None" = None,
    session_nonce: int | None = None,
    sequence: int = 1,
) -> Frame | None:
    ctx = None
    if tls_cert is not None and tls_key is not None:
        ctx = _client_context(tls_cert, tls_key)
        logger.info("TLS-подключение к %s:%d", host, port)
    else:
        logger.info("Подключение (без TLS) к %s:%d", host, port)

    try:
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(host, port, ssl=ctx),
            timeout=connection_timeout,
        )
    except (asyncio.TimeoutError, ConnectionRefusedError, OSError, ssl.SSLError) as exc:
        logger.warning("Не удалось подключиться к %s:%d: %s", host, port, exc)
        return None

    if ctx is not None:
        ssl_object = writer.transport.get_extra_info("ssl_object")
        try:
            server_node_id_bytes = get_peer_node_id(ssl_object)
        except Exception as exc:
            logger.warning(
                "TLS: сервер не прошёл проверку сертификата/NodeID: %s", exc,
            )
            writer.close()
            await writer.wait_closed()
            return None
        server_node_id = server_node_id_bytes.hex()
        logger.info("TLS handshake: сервер NodeID=%s", server_node_id)
        want = _norm_node_id(expected_node_id)
        if want is not None and server_node_id != want:
            logger.warning(
                "TLS: сервер вернул NodeID=%s, ожидался %s - отклоняем",
                server_node_id, want,
            )
            writer.close()
            await writer.wait_closed()
            return None

    if session_nonce is None:
        session_nonce = secrets.randbits(32) or 1
    wire_reserved = (
        (session_nonce & 0xFFFFFFFF) << _NONCE_SHIFT
    ) | (sequence & _SEQ_MASK)
    frame = dc_replace(
        frame,
        header=dc_replace(frame.header, reserved=wire_reserved),
    )

    decoder = StreamDecoder(max_frame_payload=max_frame_payload)
    try:
        writer.write(frame.encode())
        await writer.drain()

        loop = asyncio.get_running_loop()
        deadline = loop.time() + connection_timeout

        while True:
            remaining = deadline - loop.time()
            if remaining <= 0:
                return None
            try:
                data = await asyncio.wait_for(
                    reader.read(_READ_CHUNK_SIZE), timeout=remaining,
                )
            except asyncio.TimeoutError:
                return None
            if not data:
                return None
            try:
                frames = decoder.feed(data)
            except ValueError:
                continue
            for resp in frames:
                if expected_request_id is None or resp.header.request_id == expected_request_id:
                    return resp
    finally:
        writer.close()
        try:
            await writer.wait_closed()
        except Exception:
            pass
