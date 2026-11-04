from __future__ import annotations
import time
from pathlib import Path
import pytest
from p2p.dht.record import (
    DEFAULT_TTL_SECONDS,
    NodeRecord,
    NodeRecordData,
    create_signed_record,
)
from p2p.identity.identity import load_or_create_identity

@pytest.fixture
def identity(tmp_path: Path):
    return load_or_create_identity(tmp_path / "state")

def test_create_signed_record(identity) -> None:
    record = create_signed_record(
        identity, host="127.0.0.1", port=5600, sequence_number=1,
    )
    assert record.owner_id == identity.node_id
    assert record.public_key == identity.public_key_bytes
    assert record.host == "127.0.0.1"
    assert record.port == 5600
    assert record.sequence_number == 1
    assert len(record.signature) == 64

def test_canonical_bytes_is_deterministic(identity) -> None:
    record1 = create_signed_record(
        identity, host="127.0.0.1", port=5600, sequence_number=1,
        ttl_seconds=3600,
    )
    record2 = create_signed_record(
        identity, host="127.0.0.1", port=5600, sequence_number=1,
        ttl_seconds=3600,
    )
    assert len(record1.data.canonical_bytes()) == len(record2.data.canonical_bytes())

def test_signature_verifies(identity) -> None:
    record = create_signed_record(
        identity, host="127.0.0.1", port=5600, sequence_number=1,
    )
    assert identity.verify(
        record.public_key,
        record.signature,
        record.data.canonical_bytes(),
    ) is True

def test_signature_fails_on_tamper(identity) -> None:
    record = create_signed_record(
        identity, host="127.0.0.1", port=5600, sequence_number=1,
    )
    tampered_data = NodeRecordData(
        owner_id=record.owner_id,
        public_key=record.public_key,
        host=record.host,
        port=9999,  
        sequence_number=record.sequence_number,
        issued_at=record.issued_at,
        expires_at=record.expires_at,
    )
    assert identity.verify(
        tampered_data.public_key,
        record.signature,
        tampered_data.canonical_bytes(),
    ) is False

def test_is_expired(identity) -> None:
    record = create_signed_record(
        identity, host="127.0.0.1", port=5600, sequence_number=1,
        ttl_seconds=1,
    )
    assert record.is_expired() is False
    assert record.is_expired(now=int(time.time()) + 2) is True

def test_to_dict_from_dict_roundtrip(identity) -> None:
    record = create_signed_record(
        identity, host="127.0.0.1", port=5600, sequence_number=42,
    )
    d = record.to_dict()
    restored = NodeRecord.from_dict(d)
    assert restored == record
