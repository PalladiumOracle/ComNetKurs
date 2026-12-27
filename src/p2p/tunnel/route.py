from __future__ import annotations
import logging
from dataclasses import dataclass
from typing import Iterable, Sequence

logger = logging.getLogger(__name__)

MIN_RELAYS = 2
DEFAULT_MAX_HOPS = 4
DEFAULT_TTL = 8


class RouteError(ValueError):


@dataclass(frozen=True)
class Hop:
    node_id: bytes
    host: str
    port: int

    @property
    def node_id_hex(self) -> str:
        return self.node_id.hex()

    def address(self) -> str:
        return f"{self.host}:{self.port}"


@dataclass(frozen=True)
class TunnelRoute:
    tunnel_id: bytes
    relays: tuple[Hop, ...]
    dest: Hop
    ttl: int
    max_hops: int

    @property
    def full_path(self) -> tuple[Hop, ...]:
        return self.relays + (self.dest,)

    def relay_count(self) -> int:
        return len(self.relays)


def validate_route(route: TunnelRoute) -> None:
    if len(route.tunnel_id) < 8:
        raise RouteError(
            f"tunnel_id слишком короткий: {len(route.tunnel_id)} байт"
        )
    if route.ttl <= 0:
        raise RouteError(f"TTL должен быть положительным: {route.ttl}")
    if route.max_hops < MIN_RELAYS:
        raise RouteError(
            f"max_hops должен быть >= {MIN_RELAYS}: {route.max_hops}"
        )
    if route.relay_count() < MIN_RELAYS:
        raise RouteError(
            f"Требуется не менее {MIN_RELAYS} ретрансляторов, "
            f"получено {route.relay_count()}"
        )
    if route.relay_count() > route.max_hops:
        raise RouteError(
            f"Ретрансляторов {route.relay_count()} больше max_hops "
            f"{route.max_hops}"
        )

    if route.dest in route.relays:
        raise RouteError("Получатель присутствует среди ретрансляторов")

    path = route.full_path
    seen: set[bytes] = set()
    for hop in path:
        if hop.node_id in seen:
            raise RouteError(
                f"Петля в маршруте: node_id {hop.node_id_hex[:8]} повторяется"
            )
        if not hop.host:
            raise RouteError("Пустой host в маршруте")
        if not (1 <= hop.port <= 65535):
            raise RouteError(f"Порт вне диапазона: {hop.port}")
        seen.add(hop.node_id)


def hop_from_contact(contact) -> Hop:
    return Hop(node_id=contact.node_id, host=contact.host, port=contact.port)


def build_route(
    local_id: bytes,
    contacts: Sequence,
    dest: Hop,
    *,
    min_relays: int = MIN_RELAYS,
    max_hops: int = DEFAULT_MAX_HOPS,
    ttl: int = DEFAULT_TTL,
    tunnel_id: bytes = b"",
    exclude_ids: Iterable[bytes] = (),
) -> TunnelRoute:
    from p2p.dht.xor import xor_distance

    if not tunnel_id:
        raise RouteError("Пустой tunnel_id")
    if min_relays < MIN_RELAYS:
        raise RouteError(
            f"min_relays должен быть >= {MIN_RELAYS}: {min_relays}"
        )

    excluded = set(exclude_ids)
    candidates = []
    for contact in contacts:
        if contact.node_id == local_id:
            logger.debug("build_route: отклонён локальный узел")
            continue
        if contact.node_id == dest.node_id:
            logger.debug(
                "build_route: отклонён кандидат %s — он получатель",
                contact.node_id_hex[:8],
            )
            continue
        if contact.node_id in excluded:
            logger.debug(
                "build_route: отклонён кандидат %s — исключён (отказ)",
                contact.node_id_hex[:8],
            )
            continue
        dist = xor_distance(dest.node_id, contact.node_id)
        candidates.append((dist, contact))

    candidates.sort(key=lambda item: item[0])
    relays: list[Hop] = []
    seen: set[bytes] = set()
    for dist, contact in candidates:
        if len(relays) >= max_hops - 1:
            logger.debug(
                "build_route: достигнут лимит max_hops=%d", max_hops
            )
            break
        if contact.node_id in seen:
            continue
        relays.append(hop_from_contact(contact))
        seen.add(contact.node_id)
        logger.info(
            "build_route: выбран ретранслятор %s (XOR до dest=%d)",
            contact.node_id_hex[:8], dist,
        )

    if len(relays) < min_relays:
        raise RouteError(
            f"Не удалось набрать {min_relays} ретрансляторов: "
            f"доступно {len(relays)} кандидатов"
        )

    route = TunnelRoute(
        tunnel_id=tunnel_id,
        relays=tuple(relays),
        dest=dest,
        ttl=ttl,
        max_hops=max_hops,
    )
    validate_route(route)
    return route
