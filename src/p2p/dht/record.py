from __future__ import annotations
import struct
import time
from dataclasses import dataclass
from p2p.identity.identity import Identity

_META_STRUCT = struct.Struct(">QQQ")
assert _META_STRUCT.size == 24
DEFAULT_TTL_SECONDS = 3600

@dataclass(frozen=True)
class NodeRecordData:
    owner_id: bytes
    public_key: bytes
    host: str
    port: int
    sequence_number: int
    issued_at: int
    expires_at: int

    def canonical_bytes(self) -> bytes:
        host_bytes = self.host.encode("utf-8")
        meta = _META_STRUCT.pack(
            self.sequence_number, self.issued_at, self.expires_at,
        )
        return (
            self.owner_id
            + self.public_key
            + struct.pack(">H", len(host_bytes))
            + host_bytes
            + struct.pack(">H", self.port)
            + meta
        )

@dataclass(frozen=True)
class NodeRecord:
    data: NodeRecordData
    signature: bytes

    @property
    def owner_id(self) -> bytes:
        return self.data.owner_id

    @property
    def public_key(self) -> bytes:
        return self.data.public_key

    @property
    def host(self) -> str:
        return self.data.host

    @property
    def port(self) -> int:
        return self.data.port

    @property
    def sequence_number(self) -> int:
        return self.data.sequence_number

    @property
    def issued_at(self) -> int:
        return self.data.issued_at

    @property
    def expires_at(self) -> int:
        return self.data.expires_at

    def is_expired(self, now: int | None = None) -> bool:
        if now is None:
            now = int(time.time())
        return now >= self.data.expires_at

    def to_dict(self) -> dict:
        return {
            "owner_id": self.data.owner_id.hex(),
            "public_key": self.data.public_key.hex(),
            "host": self.data.host,
            "port": self.data.port,
            "sequence_number": self.data.sequence_number,
            "issued_at": self.data.issued_at,
            "expires_at": self.data.expires_at,
            "signature": self.signature.hex(),
        }

    @classmethod
    def from_dict(cls, data: dict) -> NodeRecord:
        record_data = NodeRecordData(
            owner_id=bytes.fromhex(data["owner_id"]),
            public_key=bytes.fromhex(data["public_key"]),
            host=data["host"],
            port=int(data["port"]),
            sequence_number=int(data["sequence_number"]),
            issued_at=int(data["issued_at"]),
            expires_at=int(data["expires_at"]),
        )
        return cls(data=record_data, signature=bytes.fromhex(data["signature"]))

def create_signed_record(
    identity: Identity,
    host: str,
    port: int,
    sequence_number: int,
    ttl_seconds: int = DEFAULT_TTL_SECONDS,
) -> NodeRecord:
    
    now = int(time.time())
    data = NodeRecordData(
        owner_id=identity.node_id,
        public_key=identity.public_key_bytes,
        host=host,
        port=port,
        sequence_number=sequence_number,
        issued_at=now,
        expires_at=now + ttl_seconds,
    )
    signature = identity.sign(data.canonical_bytes())
    return NodeRecord(data=data, signature=signature)
