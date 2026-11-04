from __future__ import annotations
import hashlib
import time
from pathlib import Path
import pytest
from p2p.dht.record import NodeRecord, NodeRecordData, create_signed_record
from p2p.dht.validation import ValidationError, validate_record
from p2p.identity.identity import load_or_create_identity

@pytest.fixture
def identity(tmp_path: Path):
    return load_or_create_identity(tmp_path / "state")

def test_valid_record_passes(identity) -> None:
    record = create_signed_record(
        identity, host="127.0.0.1", port=5600, sequence_number=1,
    )
    validate_record(record)

def test_bad_key_id_mismatch(identity) -> None:
    record = create_signed_record(
        identity, host="127.0.0.1", port=5600, sequence_number=1,
    )
    fake_data = NodeRecordData(
        owner_id=b"\x00" * 32,  
        public_key=record.public_key,
        host=record.host,
        port=record.port,
        sequence_number=record.sequence_number,
        issued_at=record.issued_at,
        expires_at=record.expires_at,
    )
    fake_record = NodeRecord(data=fake_data, signature=record.signature)
    with pytest.raises(ValidationError, match="NodeID не соответствует"):
        validate_record(fake_record)

def test_bad_signature(identity) -> None:
    record = create_signed_record(
        identity, host="127.0.0.1", port=5600, sequence_number=1,
    )
    bad_sig = bytes([record.signature[0] ^ 0xFF]) + record.signature[1:]
    bad_record = NodeRecord(data=record.data, signature=bad_sig)
    with pytest.raises(ValidationError, match="Подпись"):
        validate_record(bad_record)

def test_bad_size_owner_id(identity) -> None:
    record = create_signed_record(
        identity, host="127.0.0.1", port=5600, sequence_number=1,
    )
    bad_data = NodeRecordData(
        owner_id=b"\x00" * 31,  
        public_key=record.public_key,
        host=record.host,
        port=record.port,
        sequence_number=record.sequence_number,
        issued_at=record.issued_at,
        expires_at=record.expires_at,
    )
    bad_record = NodeRecord(data=bad_data, signature=record.signature)
    with pytest.raises(ValidationError, match="owner_id"):
        validate_record(bad_record)

def test_bad_host_empty(identity) -> None:
    record = create_signed_record(
        identity, host="127.0.0.1", port=5600, sequence_number=1,
    )
    bad_data = NodeRecordData(
        owner_id=record.owner_id,
        public_key=record.public_key,
        host="",  
        port=record.port,
        sequence_number=record.sequence_number,
        issued_at=record.issued_at,
        expires_at=record.expires_at,
    )
    bad_sig = identity.sign(bad_data.canonical_bytes())
    bad_record = NodeRecord(data=bad_data, signature=bad_sig)
    with pytest.raises(ValidationError, match="host"):
        validate_record(bad_record)

def test_bad_port_range(identity) -> None:
    record = create_signed_record(
        identity, host="127.0.0.1", port=5600, sequence_number=1,
    )
    bad_data = NodeRecordData(
        owner_id=record.owner_id,
        public_key=record.public_key,
        host=record.host,
        port=0,  
        sequence_number=record.sequence_number,
        issued_at=record.issued_at,
        expires_at=record.expires_at,
    )
    bad_sig = identity.sign(bad_data.canonical_bytes())
    bad_record = NodeRecord(data=bad_data, signature=bad_sig)
    with pytest.raises(ValidationError, match="port"):
        validate_record(bad_record)

def test_expired_record(identity) -> None:
    record = create_signed_record(
        identity, host="127.0.0.1", port=5600, sequence_number=1,
        ttl_seconds=1,
    )
    with pytest.raises(ValidationError, match="истекла"):
        validate_record(record, now=record.expires_at + 1)

def test_sequence_monotonicity(identity) -> None:
    old = create_signed_record(
        identity, host="127.0.0.1", port=5600, sequence_number=5,
    )
    new = create_signed_record(
        identity, host="127.0.0.1", port=5600, sequence_number=3,
    )
    with pytest.raises(ValidationError, match="sequence_number"):
        validate_record(new, existing=old)

def test_sequence_monotonicity_ok(identity) -> None:
    old = create_signed_record(
        identity, host="127.0.0.1", port=5600, sequence_number=1,
    )
    new = create_signed_record(
        identity, host="127.0.0.1", port=5600, sequence_number=2,
    )
    validate_record(new, existing=old)  
