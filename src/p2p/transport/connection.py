"""TCP-транспорт с опциональным TLS 1.3 (E4-2)."""
from __future__ import annotations

import asyncio
import logging
import ssl
from pathlib import Path
from typing import Awaitable, Callable

from cryptography import x509
from cryptography.x509.oid import ExtensionOID

from p2p.protocol.decoder import StreamDecoder
from p2p.protocol.frame import Frame

logger = logging.getLogger(__name__)

FrameHandler = Callable[[Frame, tuple[str, int]], Awaitable[Frame | None]]

_READ_CHUNK_SIZE = 4096


def _server_context(cert_path: Path, key_path: Path) -> ssl.SSLContext:
    ctx = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
    ctx.minimum_version = ssl.TLSVersion.TLSv1_3
    ctx.maximum_version = ssl.TLSVersion.TLSv1_3
    ctx.load_cert_chain(certfile=cert_path, keyfile=key_path)
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    return ctx


def _client_context(cert_path: Path, key_path: Path) -> ssl.SSLContext:
    ctx = ssl.create_default_context(ssl.Purpose.SERVER_AUTH)
    ctx.minimum_version = ssl.TLSVersion.TLSv1_3
    ctx.maximum_version = ssl.TLSVersion.TLSv1_3
    ctx.load_cert_chain(certfile=cert_path, keyfile=key_path)
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    return ctx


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
    """Запускает TCP-сервер. Если переданы tls_cert и tls_key — включает TLS 1.3."""
    ctx = None
    if tls_cert is not None and tls_key is not None:
        ctx = _server_context(tls_cert, tls_key)
        logger.info("TLS включён")
    else:
        logger.info("TLS выключен (используется обычный TCP)")

    async def handle_client(
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        peer = writer.get_extra_info("peername")
        if ctx is not None:
            ssl_object = writer.transport.get_extra_info("ssl_object")
            client_cert_der = ssl_object.getpeercert(binary_form=True) if ssl_object else None
            if client_cert_der:
                node_id = _extract_node_id_from_cert(client_cert_der)
                logger.info("TLS handshake: клиент NodeID=%s", node_id)

        logger.info("Соединение установлено: %s", peer)
        decoder = StreamDecoder(max_frame_payload=max_frame_payload)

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
                try:
                    frames = decoder.feed(data)
                except ValueError as exc:
                    logger.warning("Ошибка декодирования от %s: %s", peer, exc)
                    break
                for frame in frames:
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
    expected_node_id: str | None = None,
) -> Frame | None:
    """Подключается и отправляет кадр. Если переданы tls_cert и tls_key — TLS 1.3."""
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
        server_cert_der = ssl_object.getpeercert(binary_form=True) if ssl_object else None
        if server_cert_der:
            server_node_id = _extract_node_id_from_cert(server_cert_der)
            logger.info("TLS handshake: сервер NodeID=%s", server_node_id)
            if expected_node_id is not None and server_node_id != expected_node_id:
                logger.warning(
                    "TLS: сервер вернул NodeID=%s, ожидался %s — отклоняем",
                    server_node_id, expected_node_id,
                )
                writer.close()
                await writer.wait_closed()
                return None
        else:
            logger.warning("TLS: сервер без сертификата")
            writer.close()
            await writer.wait_closed()
            return None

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
