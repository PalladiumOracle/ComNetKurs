from __future__ import annotations
import base64
import hashlib
import logging
import time
from dataclasses import dataclass, field

logger = logging.getLogger(__name__)

DEFAULT_BLOCK_SIZE = 64 * 1024  
MAX_BLOCK_RETRIES = 8


class FileTransferError(RuntimeError):
    pass


@dataclass(frozen=True)
class BlockMeta:
    index: int
    sha256: str
    size: int

    def to_dict(self) -> dict:
        return {"index": self.index, "sha256": self.sha256, "size": self.size}

    @classmethod
    def from_dict(cls, d: dict) -> "BlockMeta":
        return cls(index=int(d["index"]), sha256=str(d["sha256"]),
                   size=int(d["size"]))


@dataclass
class FileManifest:
    file_id: str            
    name: str
    size: int
    block_size: int
    blocks: list[BlockMeta] = field(default_factory=list)

    def to_dict(self) -> dict:
        return {
            "file_id": self.file_id,
            "name": self.name,
            "size": self.size,
            "block_size": self.block_size,
            "blocks": [b.to_dict() for b in self.blocks],
        }

    @classmethod
    def from_dict(cls, d: dict) -> "FileManifest":
        return cls(
            file_id=str(d["file_id"]),
            name=str(d["name"]),
            size=int(d["size"]),
            block_size=int(d["block_size"]),
            blocks=[BlockMeta.from_dict(b) for b in d.get("blocks", [])],
        )


@dataclass
class FileChunker:
    block_size: int = DEFAULT_BLOCK_SIZE

    def __post_init__(self) -> None:
        if self.block_size <= 0:
            raise FileTransferError("block_size должен быть положительным")

    def build_manifest(self, name: str, data: bytes) -> FileManifest:
        file_hash = hashlib.sha256(data).hexdigest()
        blocks: list[BlockMeta] = []
        for i in range(0, len(data), self.block_size):
            chunk = data[i:i + self.block_size]
            blocks.append(BlockMeta(
                index=len(blocks),
                sha256=hashlib.sha256(chunk).hexdigest(),
                size=len(chunk),
            ))
        return FileManifest(
            file_id=file_hash,
            name=name,
            size=len(data),
            block_size=self.block_size,
            blocks=blocks,
        )

    def iter_blocks(self, data: bytes):
        for i in range(0, len(data), self.block_size):
            yield i // self.block_size, data[i:i + self.block_size]


class FileAssembler:
    def __init__(self, manifest: FileManifest) -> None:
        self.manifest = manifest
        self._by_hash: dict[str, bytes] = {}      
        self._by_index: dict[int, bytes] = {}     
        self._meta_by_index: dict[int, BlockMeta] = {
            b.index: b for b in manifest.blocks
        }
        self.duplicate_blocks = 0
        self.rejected_blocks = 0
        self.received_at: float = 0.0

    @property
    def unique_blocks(self) -> int:
        return len(self._by_hash)

    @property
    def received_count(self) -> int:
        return len(self._by_index)

    def is_complete(self) -> bool:
        return self.received_count == len(self.manifest.blocks)

    def add_block(self, index: int, data: bytes) -> str:
        meta = self._meta_by_index.get(index)
        if meta is None:
            self.rejected_blocks += 1
            return "rejected"
        block_hash = hashlib.sha256(data).hexdigest()
        if block_hash != meta.sha256 or len(data) != meta.size:
            self.rejected_blocks += 1
            logger.warning(
                "Блок %d отклонён: хеш/размер не совпадают с манифестом", index
            )
            return "rejected"
        if index in self._by_index:
            self.duplicate_blocks += 1
            return "duplicate"
        self._by_index[index] = data
        if block_hash not in self._by_hash:
            self._by_hash[block_hash] = data
        else:
            self.duplicate_blocks += 1
        if not self.received_at:
            self.received_at = time.time()
        return "ok"

    def assemble(self) -> bytes:
        if not self.is_complete():
            missing = sorted(set(self._meta_by_index) - set(self._by_index))
            raise FileTransferError(
                f"Файл неполон: отсутствуют блоки {missing[:8]}..."
            )
        data = b"".join(self._by_index[i] for i in range(len(self.manifest.blocks)))
        root = hashlib.sha256(data).hexdigest()
        if root != self.manifest.file_id:
            raise FileTransferError(
                f"Корневой хеш не совпадает: {root[:8]} != {self.manifest.file_id[:8]}"
            )
        return data

    def stats(self) -> dict:
        return {
            "file_id": self.manifest.file_id,
            "name": self.manifest.name,
            "size": self.manifest.size,
            "blocks_total": len(self.manifest.blocks),
            "blocks_received": self.received_count,
            "unique_blocks": self.unique_blocks,
            "duplicate_blocks": self.duplicate_blocks,
            "rejected_blocks": self.rejected_blocks,
            "complete": self.is_complete(),
        }


def chunk_payload_b64(chunk: bytes) -> str:
    return base64.b64encode(chunk).decode("ascii")


def chunk_payload_from_b64(value: str) -> bytes:
    try:
        return base64.b64decode(value.encode("ascii"), validate=True)
    except Exception as exc:
        raise FileTransferError(f"Некорректный base64 блока: {exc}") from exc


def make_chunk_frame_payload(manifest: FileManifest, index: int,
                             chunk: bytes) -> dict:
    """JSON-полезная нагрузка кадра FILE_CHUNK (блок данных)."""
    return {
        "file_id": manifest.file_id,
        "name": manifest.name,
        "index": index,
        "size": manifest.size,
        "block_size": manifest.block_size,
        "total_blocks": len(manifest.blocks),
        "block_sha256": manifest.blocks[index].sha256,
        "data_b64": chunk_payload_b64(chunk),
    }


MANIFEST_INDEX = -1


def make_manifest_payload(manifest: FileManifest) -> dict:
    """JSON-полезная нагрузка кадра FILE_CHUNK с манифестом (index=-1)."""
    return {
        "file_id": manifest.file_id,
        "name": manifest.name,
        "index": MANIFEST_INDEX,
        "size": manifest.size,
        "block_size": manifest.block_size,
        "total_blocks": len(manifest.blocks),
        "manifest": manifest.to_dict(),
        "data_b64": "",
    }


class FileTransfer:
    def __init__(self, node, chunker: Optional[FileChunker] = None) -> None:
        self.node = node
        self.chunker = chunker or FileChunker()
        self._assemblers: dict[str, FileAssembler] = {}

    async def send_file(
        self,
        dest_hop,
        data: bytes,
        name: str,
        *,
        block_size: int = DEFAULT_BLOCK_SIZE,
        netem=None,
        timeout: float = 10.0,
    ) -> dict:
        from p2p.protocol.frame import FRAME_TYPE_FILE_CHUNK

        chunker = FileChunker(block_size=block_size)
        manifest = chunker.build_manifest(name, data)
        await self._send_with_retries(
            dest_hop, FRAME_TYPE_FILE_CHUNK,
            make_manifest_payload(manifest), netem, timeout,
        )

        stats = {
            "file_id": manifest.file_id,
            "name": name,
            "size": manifest.size,
            "total_blocks": len(manifest.blocks),
            "sent_blocks": 0,
            "retries": 0,
            "unique_blocks": len({b.sha256 for b in manifest.blocks}),
            "started_at": time.time(),
        }
        for index, chunk in chunker.iter_blocks(data):
            await self._send_with_retries(
                dest_hop, FRAME_TYPE_FILE_CHUNK,
                make_chunk_frame_payload(manifest, index, chunk),
                netem, timeout, stats,
            )
            stats["sent_blocks"] += 1
        stats["finished_at"] = time.time()
        stats["duration_sec"] = round(
            stats["finished_at"] - stats["started_at"], 6
        )
        return stats

    async def _send_with_retries(
        self, dest_hop, frame_type: int, payload: dict,
        netem, timeout: float, stats: dict | None = None,
    ) -> dict:
        last: Optional[dict] = None
        for attempt in range(MAX_BLOCK_RETRIES):
            if netem is not None and await netem.before_send():
                if stats is not None:
                    stats["retries"] += 1
                continue
            resp = await self.node.file_send(
                dest_hop, frame_type, payload, timeout=timeout,
            )
            if resp is not None and resp.get("status") in (
                "ok", "duplicate", "complete",
            ):
                return resp
            last = resp
            if stats is not None:
                stats["retries"] += 1
        raise FileTransferError(
            f"Блок не доставлен после {MAX_BLOCK_RETRIES} попыток: {last}"
        )

    def on_chunk(self, payload: dict) -> dict:
        index = int(payload.get("index", -2))
        if index == MANIFEST_INDEX:
            manifest_dict = payload.get("manifest")
            if not manifest_dict:
                return {"status": "error", "reason": "нет манифеста"}
            manifest = FileManifest.from_dict(manifest_dict)
            self._assemblers[manifest.file_id] = FileAssembler(manifest)
            return {"status": "ok", "phase": "manifest"}

        file_id = payload.get("file_id")
        assembler = self._assemblers.get(file_id)
        if assembler is None:
            return {"status": "error", "reason": "манифест не получен"}

        try:
            data = chunk_payload_from_b64(payload.get("data_b64", ""))
        except FileTransferError as exc:
            return {"status": "error", "reason": str(exc)}

        status = assembler.add_block(index, data)
        if status == "rejected":
            return {"status": "rejected", "reason": "хеш блока не совпал"}

        if assembler.is_complete():
            try:
                file_data = assembler.assemble()
            except FileTransferError as exc:
                return {"status": "error", "reason": str(exc)}
            self.node.received_files[bytes.fromhex(file_id)] = file_data
            return {"status": "complete", "stats": assembler.stats()}
        return {"status": status, "received": assembler.received_count,
                "total": len(assembler.manifest.blocks)}
