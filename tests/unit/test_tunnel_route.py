from __future__ import annotations
import pytest
from p2p.tunnel.route import (
    Hop,
    RouteError,
    TunnelRoute,
    build_route,
    validate_route,
)


def make_hop(seed: int, port: int | None = None) -> Hop:
    return Hop(node_id=bytes([seed]) + b"\x00" * 31, host="127.0.0.1",
               port=port or (5100 + seed))


def valid_route() -> TunnelRoute:
    return TunnelRoute(
        tunnel_id=b"\x01" * 16,
        relays=(make_hop(1), make_hop(2)),
        dest=make_hop(3),
        ttl=8,
        max_hops=4,
    )


class TestValidateRoute:
    def test_valid_route_passes(self) -> None:
        validate_route(valid_route())

    def test_too_few_relays_rejected(self) -> None:
        route = TunnelRoute(
            tunnel_id=b"\x01" * 16,
            relays=(make_hop(1),),
            dest=make_hop(3),
            ttl=8,
            max_hops=4,
        )
        with pytest.raises(RouteError, match="ретрансляторов"):
            validate_route(route)

    def test_no_relays_rejected(self) -> None:
        route = TunnelRoute(
            tunnel_id=b"\x01" * 16,
            relays=(),
            dest=make_hop(3),
            ttl=8,
            max_hops=4,
        )
        with pytest.raises(RouteError):
            validate_route(route)

    def test_loop_rejected(self) -> None:
        route = TunnelRoute(
            tunnel_id=b"\x01" * 16,
            relays=(make_hop(1), make_hop(1)),
            dest=make_hop(3),
            ttl=8,
            max_hops=4,
        )
        with pytest.raises(RouteError, match="Петля"):
            validate_route(route)

    def test_dest_in_relays_rejected(self) -> None:
        route = TunnelRoute(
            tunnel_id=b"\x01" * 16,
            relays=(make_hop(1), make_hop(3)),
            dest=make_hop(3),
            ttl=8,
            max_hops=4,
        )
        with pytest.raises(RouteError, match="среди ретрансляторов"):
            validate_route(route)

    def test_nonpositive_ttl_rejected(self) -> None:
        route = TunnelRoute(
            tunnel_id=b"\x01" * 16,
            relays=(make_hop(1), make_hop(2)),
            dest=make_hop(3),
            ttl=0,
            max_hops=4,
        )
        with pytest.raises(RouteError, match="TTL"):
            validate_route(route)

    def test_max_hops_too_small_rejected(self) -> None:
        route = TunnelRoute(
            tunnel_id=b"\x01" * 16,
            relays=(make_hop(1), make_hop(2)),
            dest=make_hop(3),
            ttl=8,
            max_hops=1,
        )
        with pytest.raises(RouteError, match="max_hops"):
            validate_route(route)

    def test_more_relays_than_max_hops_rejected(self) -> None:
        route = TunnelRoute(
            tunnel_id=b"\x01" * 16,
            relays=(make_hop(1), make_hop(2), make_hop(4)),
            dest=make_hop(3),
            ttl=8,
            max_hops=2,
        )
        with pytest.raises(RouteError, match="max_hops"):
            validate_route(route)

    def test_short_tunnel_id_rejected(self) -> None:
        route = TunnelRoute(
            tunnel_id=b"\x01",
            relays=(make_hop(1), make_hop(2)),
            dest=make_hop(3),
            ttl=8,
            max_hops=4,
        )
        with pytest.raises(RouteError, match="tunnel_id"):
            validate_route(route)

    def test_full_path_contains_relays_then_dest(self) -> None:
        route = valid_route()
        path = route.full_path
        assert len(path) == 3
        assert path[-1] == route.dest
        assert route.relay_count() == 2


class _FakeContact:
    def __init__(self, seed: int) -> None:
        self.node_id = bytes([seed]) + b"\x00" * 31
        self.public_key = b"\x00" * 32
        self.host = "127.0.0.1"
        self.port = 5100 + seed

    @property
    def node_id_hex(self) -> str:
        return self.node_id.hex()


class TestBuildRoute:
    def test_builds_route_with_min_relays(self) -> None:
        contacts = [_FakeContact(i) for i in range(1, 6)]
        dest = _FakeContact(9)
        route = build_route(
            local_id=bytes([0]) + b"\x00" * 31,
            contacts=contacts,
            dest=Hop(dest.node_id, dest.host, dest.port),
            min_relays=2,
            tunnel_id=b"\x02" * 16,
        )
        assert route.relay_count() >= 2
        assert route.dest.node_id == dest.node_id
        validate_route(route)

    def test_excludes_local_and_dest(self) -> None:
        local = bytes([0]) + b"\x00" * 31
        dest = _FakeContact(9)
        contacts = [_FakeContact(0), _FakeContact(9), _FakeContact(1),
                    _FakeContact(2)]
        route = build_route(
            local_id=local,
            contacts=contacts,
            dest=Hop(dest.node_id, dest.host, dest.port),
            min_relays=2,
            tunnel_id=b"\x02" * 16,
        )
        ids = [h.node_id for h in route.full_path]
        assert local not in ids
        assert ids.count(dest.node_id) == 1  

    def test_exclude_ids_honored(self) -> None:
        contacts = [_FakeContact(i) for i in range(1, 6)]
        dest = _FakeContact(9)
        excluded = {bytes([1]) + b"\x00" * 31}
        route = build_route(
            local_id=bytes([0]) + b"\x00" * 31,
            contacts=contacts,
            dest=Hop(dest.node_id, dest.host, dest.port),
            min_relays=2,
            tunnel_id=b"\x02" * 16,
            exclude_ids=excluded,
        )
        ids = [h.node_id for h in route.relays]
        assert bytes([1]) + b"\x00" * 31 not in ids

    def test_not_enough_candidates_rejected(self) -> None:
        contacts = [_FakeContact(1)]
        dest = _FakeContact(9)
        with pytest.raises(RouteError, match="Не удалось набрать"):
            build_route(
                local_id=bytes([0]) + b"\x00" * 31,
                contacts=contacts,
                dest=Hop(dest.node_id, dest.host, dest.port),
                min_relays=2,
                tunnel_id=b"\x02" * 16,
            )

    def test_relays_sorted_by_xor_proximity_to_dest(self) -> None:
        contacts = [_FakeContact(i) for i in range(1, 8)]
        dest = _FakeContact(9)
        route = build_route(
            local_id=bytes([0]) + b"\x00" * 31,
            contacts=contacts,
            dest=Hop(dest.node_id, dest.host, dest.port),
            min_relays=3,
            tunnel_id=b"\x02" * 16,
        )
        from p2p.dht.xor import xor_distance

        dists = [xor_distance(dest.node_id, h.node_id) for h in route.relays]
        assert dists == sorted(dists), "ретрансляторы не отсортированы по близости"
