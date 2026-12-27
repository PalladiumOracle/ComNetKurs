from __future__ import annotations
import hashlib
from pathlib import Path
import pytest
from p2p.dht.alias import (
    AliasError,
    alias_dht_key,
    create_signed_alias,
    normalize_alias,
    validate_alias,
)
from p2p.identity.identity import load_or_create_identity

@pytest.fixture
def identity(tmp_path: Path):
    return load_or_create_identity(tmp_path / "state")

def test_normalize_basic() -> None:
    assert normalize_alias("John") == "john"
    assert normalize_alias("  Paul  ") == "paul"
    assert normalize_alias("George") == "george"


def test_normalize_invalid() -> None:
    with pytest.raises(AliasError):
        normalize_alias("ab")  
    with pytest.raises(AliasError):
        normalize_alias("a" * 33)  
    with pytest.raises(AliasError):
        normalize_alias("user!name")  
    with pytest.raises(AliasError):
        normalize_alias("user name")  

def test_alias_dht_key_deterministic() -> None:
    key1 = alias_dht_key("John")
    key2 = alias_dht_key("john")
    assert key1 == key2  
    assert len(key1) == 32

def test_alias_dht_key_known_vector() -> None:
    key = alias_dht_key("john")
    expected = hashlib.sha256(b"alias:" + b"john").digest()
    assert key == expected

def test_create_and_verify_alias(identity) -> None:
    record = create_signed_alias(identity, "john")
    assert record.alias == "john"
    assert record.owner_id == identity.node_id
    validate_alias(record)

def test_conflict_rejected(identity, tmp_path: Path) -> None:
    other_identity = load_or_create_identity(tmp_path / "other")
    rec1 = create_signed_alias(identity, "john")
    rec2 = create_signed_alias(other_identity, "john")
    with pytest.raises(AliasError, match="занят"):
        validate_alias(rec2, existing=rec1)

def test_same_owner_ok(identity) -> None:
    rec1 = create_signed_alias(identity, "john", sequence_number=1)
    rec2 = create_signed_alias(identity, "john", sequence_number=2)
    validate_alias(rec2, existing=rec1)

def test_roundtrip_dict(identity) -> None:
    record = create_signed_alias(identity, "john")
    d = record.to_dict()
    restored = type(record).from_dict(d)
    assert restored.alias == record.alias
    assert restored.owner_id == record.owner_id
    assert restored.signature == record.signature
