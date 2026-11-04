from __future__ import annotations
import hashlib
import logging
import time
from typing import Optional
from p2p.dht.record import NodeRecord
from p2p.identity.identity import Identity

logger = logging.getLogger(__name__)
OWNER_ID_SIZE = 32
PUBLIC_KEY_SIZE = 32
SIGNATURE_SIZE = 64


class ValidationError(ValueError):
    """Ошибка валидации записи."""


def validate_record(
    record: NodeRecord,
    *,
    existing: Optional[NodeRecord] = None,
    now: Optional[int] = None,
) -> None:
    
    if now is None:
        now = int(time.time())

    if len(record.owner_id) != OWNER_ID_SIZE:
        raise ValidationError(
            f"owner_id должен быть {OWNER_ID_SIZE} байт, "
            f"получено {len(record.owner_id)}"
        )
    if len(record.public_key) != PUBLIC_KEY_SIZE:
        raise ValidationError(
            f"public_key должен быть {PUBLIC_KEY_SIZE} байт, "
            f"получено {len(record.public_key)}"
        )
    if len(record.signature) != SIGNATURE_SIZE:
        raise ValidationError(
            f"signature должен быть {SIGNATURE_SIZE} байт, "
            f"получено {len(record.signature)}"
        )

    expected_id = hashlib.sha256(record.public_key).digest()
    if expected_id != record.owner_id:
        raise ValidationError(
            f"NodeID не соответствует public_key "
            f"(SHA256={expected_id.hex()[:8]}..., "
            f"owner_id={record.owner_id.hex()[:8]}...)"
        )

    if not Identity.verify(
        record.public_key,
        record.signature,
        record.data.canonical_bytes(),
    ):
        raise ValidationError("Подпись не прошла проверку")

    if not record.host:
        raise ValidationError("host не может быть пустым")
    if not (1 <= record.port <= 65535):
        raise ValidationError(
            f"port вне диапазона 1..65535: {record.port}"
        )

    if now >= record.expires_at:
        raise ValidationError(
            f"Запись истекла (now={now}, expires_at={record.expires_at})"
        )
    if record.issued_at > now:
        raise ValidationError(
            f"issued_at в будущем (issued_at={record.issued_at}, now={now})"
        )

    if existing is not None:
        if record.sequence_number <= existing.sequence_number:
            raise ValidationError(
                f"sequence_number должен расти: "
                f"новый={record.sequence_number}, "
                f"старый={existing.sequence_number}"
            )
