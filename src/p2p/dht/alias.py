from __future__ import annotations
import hashlib
import re
import struct
import time
from dataclasses import dataclass
from p2p.identity.identity import Identity

_ALIAS_RE = re.compile(r"^[a-z0-9_-]{3,32}$")
_META_STRUCT = struct.Struct(">QQ")

class AliasError(ValueError):
    pass

def normalize_alias(alias: str) -> str:
    normalized = alias.strip().lower()
    if not _ALIAS_RE.match(normalized):
        raise AliasError(f"Псевдоним '{alias}' не соответствует формату")
    return normalized

def alias_dht_key(alias: str) -> bytes:
    return hashlib.sha256(b"alias:" + normalize_alias(alias).encode("utf-8")).digest()

@dataclass(frozen=True)
class AliasData:
    alias: str
    owner_id: bytes
    public_key: bytes
    sequence_number: int
    issued_at: int

    def canonical_bytes(self) -> bytes:
        a = self.alias.encode("utf-8")
        meta = _META_STRUCT.pack(self.sequence_number, self.issued_at)
        return (
            struct.pack(">H", len(a)) + a
            + self.owner_id + self.public_key + meta
        )

@dataclass(frozen=True)
class AliasRecord:
    data: AliasData
    signature: bytes

    @property
    def alias(self) -> str:
        return self.data.alias

    @property
    def owner_id(self) -> bytes:
        return self.data.owner_id

    def to_dict(self) -> dict:
        return {
            "alias": self.data.alias,
            "owner_id": self.data.owner_id.hex(),
            "public_key": self.data.public_key.hex(),
            "sequence_number": self.data.sequence_number,
            "issued_at": self.data.issued_at,
            "signature": self.signature.hex(),
        }

    @classmethod
    def from_dict(cls, d: dict) -> AliasRecord:
        data = AliasData(
            alias=d["alias"],
            owner_id=bytes.fromhex(d["owner_id"]),
            public_key=bytes.fromhex(d["public_key"]),
            sequence_number=int(d["sequence_number"]),
            issued_at=int(d["issued_at"]),
        )
        return cls(data=data, signature=bytes.fromhex(d["signature"]))

def create_signed_alias(
    identity: Identity, alias: str, sequence_number: int = 1,
) -> AliasRecord:
    normalized = normalize_alias(alias)
    now = int(time.time())
    data = AliasData(
        alias=normalized,
        owner_id=identity.node_id,
        public_key=identity.public_key_bytes,
        sequence_number=sequence_number,
        issued_at=now,
    )
    sig = identity.sign(data.canonical_bytes())
    return AliasRecord(data=data, signature=sig)

def validate_alias(record: AliasRecord, existing: AliasRecord | None = None) -> None:
    normalize_alias(record.alias)
    if not Identity.verify(
        record.data.public_key, record.signature, record.data.canonical_bytes(),
    ):
        raise AliasError("Подпись псевдонима не прошла проверку")
    if existing is not None:
        if existing.owner_id != record.owner_id:
            raise AliasError(f"Псевдоним '{record.alias}' уже занят")
        if record.data.sequence_number < existing.data.sequence_number:
            raise AliasError(
                "Откат sequence_number запрещён: "
                f"{record.data.sequence_number} < {existing.data.sequence_number}"
            )

