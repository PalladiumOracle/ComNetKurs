import pytest
from p2p.transport.connection import ReplayGuard, _NONCE_SHIFT, _SEQ_MASK


@pytest.fixture()
def guard() -> ReplayGuard:
    return ReplayGuard()


def test_first_frame_in_session_accepted(guard) -> None:
    assert guard.check_and_register("peer1", 1001, 1) is True


def test_replay_in_current_session_rejected(guard) -> None:
    peer, nonce = "peer1", 777
    assert guard.check_and_register(peer, nonce, 1) is True
    assert guard.check_and_register(peer, nonce, 1) is False
    assert guard.check_and_register(peer, nonce, 2) is True
    assert guard.check_and_register(peer, nonce, 1) is False


def test_replay_in_new_session_rejected(guard) -> None:
    peer, nonce = "peer1", 42
    assert guard.check_and_register(peer, nonce, 10) is True
    assert guard.check_and_register(peer, nonce, 5) is False
    assert guard.check_and_register(peer, nonce, 10) is False
    assert guard.check_and_register(peer, nonce, 11) is True


def test_zero_nonce_rejected(guard) -> None:
    assert guard.check_and_register("peer1", 0, 1) is False


def test_zero_and_overflow_sequence_rejected(guard) -> None:
    assert guard.check_and_register("peer1", 1001, 0) is False
    assert guard.check_and_register("peer1", 1001, _SEQ_MASK + 1) is False


def test_sessions_are_independent(guard) -> None:
    assert guard.check_and_register("peer1", 555, 3) is True
    assert guard.check_and_register("peer2", 555, 3) is True


def test_lru_eviction(guard) -> None:
    small = ReplayGuard(max_sessions=2)
    assert small.check_and_register("p1", 11, 5) is True
    assert small.check_and_register("p2", 22, 5) is True
    assert small.check_and_register("p3", 33, 5) is True
    # p1 вытеснен из LRU, поэтому его кадр принимается как новый
    assert small.check_and_register("p1", 11, 5) is True
    # p2 был вытеснен регистратурой p1, поэтому заниженный счётчик принимается
    assert small.check_and_register("p2", 22, 4) is True
    # а повтор того же счётчика в помнящейся сессии p2 отклоняется
    assert small.check_and_register("p2", 22, 4) is False


def test_reserved_packing_roundtrip() -> None:
    nonce, seq = 0xAABBCCDD, 7
    wire = (nonce << _NONCE_SHIFT) | (seq & _SEQ_MASK)
    assert wire >> _NONCE_SHIFT == nonce
    assert wire & _SEQ_MASK == seq
    packed_nonce = wire >> _NONCE_SHIFT
    packed_seq = wire & _SEQ_MASK
    assert ReplayGuard().check_and_register("peer1", packed_nonce, packed_seq) is True
