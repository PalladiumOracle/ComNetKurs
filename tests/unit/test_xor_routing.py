from __future__ import annotations
import hashlib
import time
import pytest
import os
from p2p.dht.routing import Contact, KBucket, RoutingTable
from p2p.dht.xor import bucket_index, sort_by_distance, xor_distance

def make_contact(node_id: bytes | None = None, host: str = "127.0.0.1", port: int = 5001) -> Contact:
    if node_id is None:
        pubkey = os.urandom(32)
        node_id = hashlib.sha256(pubkey).digest()
    else:
        pubkey = node_id
    return Contact(node_id=node_id, public_key=pubkey, host=host, port=port)

def test_xor_distance_symmetric() -> None:
    a = b"\x00" * 32
    b = b"\x01" + b"\x00" * 31
    assert xor_distance(a, b) == xor_distance(b, a)
    assert xor_distance(a, a) == 0


def test_xor_distance_length_mismatch() -> None:
    with pytest.raises(ValueError):
        xor_distance(b"\x00" * 32, b"\x00" * 31)


def test_bucket_index() -> None:
    local = b"\x00" * 32
    assert bucket_index(local, b"\x80" + b"\x00" * 31) == 0
    assert bucket_index(local, b"\x40" + b"\x00" * 31) == 1
    assert bucket_index(local, b"\x00" * 31 + b"\x01") == 255
    assert bucket_index(local, local) == -1


def test_sort_by_distance() -> None:
    target = b"\x00" * 32
    ids = [
        b"\xff" + b"\x00" * 31,  
        b"\x00" * 32,            
        b"\x00" * 31 + b"\x01",  
    ]
    sorted_ids = sort_by_distance(target, ids)
    assert sorted_ids[0] == b"\x00" * 32
    assert sorted_ids[1] == b"\x00" * 31 + b"\x01"
    assert sorted_ids[2] == b"\xff" + b"\x00" * 31

class TestKBucket:
    def test_capacity(self) -> None:
        bucket = KBucket(k=3)
        for i in range(3):
            assert bucket.add(make_contact()) is True
        assert bucket.add(make_contact()) is False
        assert len(bucket.contacts) == 3

    def test_update_existing(self) -> None:
        bucket = KBucket(k=3)
        c = make_contact()
        bucket.add(c)
        c.last_seen = 0
        c2 = make_contact(node_id=c.node_id, host="10.0.0.1")
        assert bucket.add(c2) is True
        assert len(bucket.contacts) == 1
        assert bucket.contacts[0].host == "10.0.0.1"
        assert bucket.contacts[0].last_seen > 0

    def test_lru_and_replace(self) -> None:
        bucket = KBucket(k=2)
        c1 = make_contact()
        c1.last_seen = 100
        c2 = make_contact()
        c2.last_seen = 200
        bucket.add(c1)
        bucket.add(c2)

        lru = bucket.get_lru()
        assert lru is not None and lru.node_id == c1.node_id

        new_c = make_contact()
        replaced = bucket.replace_lru(new_c)
        assert replaced is not None and replaced.node_id == c1.node_id
        assert len(bucket.contacts) == 2
        assert any(c.node_id == new_c.node_id for c in bucket.contacts)

class TestRoutingTable:
    def test_add_self_rejected(self) -> None:
        local = make_contact().node_id 
        table = RoutingTable(local, k=8)
        status, _ = table.add_contact(make_contact(node_id=local))
        assert status == "self"

    def test_add_duplicate(self) -> None:
        local = b"\x00" * 32
        table = RoutingTable(local, k=8)
        
        c = make_contact()
        s1, _ = table.add_contact(c)
        s2, _ = table.add_contact(c)
        
        assert s1 == "added"
        assert s2 == "updated"
        assert table.size() == 1

    def test_full_bucket_returns_lru(self) -> None:
        local = b"\x00" * 32
        table = RoutingTable(local, k=2)
        
        c1 = make_contact()
        c2 = make_contact()
        c3 = make_contact()
        
        c1.last_seen = 100
        c2.last_seen = 200
        
        table._bucket(0).add(c1)
        table._bucket(0).add(c2)

        status, lru = table.add_contact(c3)
        bucket = table._bucket(0)
        assert bucket.add(c3) is False
        assert bucket.get_lru() is not None

    def test_closest(self) -> None:
        local = b"\x00" * 32
        table = RoutingTable(local, k=8)
        
        contacts = [make_contact() for _ in range(5)]
        for c in contacts:
            table.add_contact(c)
            
        closest = table.closest(local, limit=3)
        assert len(closest) == 3
        distances = [xor_distance(local, c.node_id) for c in closest]
        assert distances == sorted(distances)

class TestE2_2_KeyValidation:
    def test_add_contact_with_valid_key(self) -> None:
        local = b"\x00" * 32
        table = RoutingTable(local, k=8)
        
        pubkey = b"\x11" * 32
        node_id = hashlib.sha256(pubkey).digest()
        contact = Contact(node_id=node_id, public_key=pubkey, host="127.0.0.1", port=5001)
        
        status, _ = table.add_contact(contact)
        assert status == "added"
        assert table.size() == 1

    def test_add_contact_with_bad_key_rejected(self) -> None:
        local = b"\x00" * 32
        table = RoutingTable(local, k=8)
        
        pubkey = b"\x11" * 32
        fake_node_id = b"\x22" * 32 
        contact = Contact(node_id=fake_node_id, public_key=pubkey, host="127.0.0.1", port=5001)
        
        status, _ = table.add_contact(contact)
        assert status == "bad_key"
        assert table.size() == 0
