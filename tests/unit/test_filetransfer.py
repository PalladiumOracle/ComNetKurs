from __future__ import annotations
import hashlib
import os
import pytest
from p2p.filetransfer import (
    DEFAULT_BLOCK_SIZE,
    FileAssembler,
    FileChunker,
    FileManifest,
    FileTransferError,
    MANIFEST_INDEX,
    chunk_payload_b64,
    chunk_payload_from_b64,
    make_chunk_frame_payload,
    make_manifest_payload,
)


def test_chunker_splits_and_hashes():
    data = os.urandom(1000)
    chunker = FileChunker(block_size=256)
    manifest = chunker.build_manifest("f.bin", data)
    assert manifest.size == 1000
    assert manifest.block_size == 256
    assert len(manifest.blocks) == 4  
    assert manifest.file_id == hashlib.sha256(data).hexdigest()
    for i, (idx, chunk) in enumerate(chunker.iter_blocks(data)):
        assert idx == i
        assert manifest.blocks[i].sha256 == hashlib.sha256(chunk).hexdigest()
        assert manifest.blocks[i].size == len(chunk)


def test_chunker_rejects_bad_block_size():
    with pytest.raises(FileTransferError):
        FileChunker(block_size=0)


def test_assembler_dedup_same_content_blocks():
    data = b"A" * 8 + b"B" * 8 + b"A" * 8 + b"A" * 8
    chunker = FileChunker(block_size=8)
    manifest = chunker.build_manifest("dup.bin", data)
    assembler = FileAssembler(manifest)
    statuses = [assembler.add_block(i, ch) for i, ch in chunker.iter_blocks(data)]
    assert statuses == ["ok", "ok", "ok", "ok"]
    assert assembler.unique_blocks == 2  
    assert assembler.duplicate_blocks == 2  
    assert assembler.is_complete()
    assert assembler.assemble() == data


def test_assembler_duplicate_index_is_duplicate_status():
    data = b"A" * 8 + b"B" * 8
    chunker = FileChunker(block_size=8)
    manifest = chunker.build_manifest("dup2.bin", data)
    assembler = FileAssembler(manifest)
    assert assembler.add_block(0, b"A" * 8) == "ok"
    assert assembler.add_block(0, b"A" * 8) == "duplicate"
    assert assembler.add_block(1, b"B" * 8) == "ok"
    assert assembler.unique_blocks == 2
    assert assembler.duplicate_blocks == 1


def test_assembler_rejects_corrupted_block():
    data = os.urandom(64)
    chunker = FileChunker(block_size=32)
    manifest = chunker.build_manifest("f.bin", data)
    assembler = FileAssembler(manifest)
    blocks = list(chunker.iter_blocks(data))
    assert assembler.add_block(0, blocks[0][1]) == "ok"
    bad = os.urandom(32)
    assert assembler.add_block(1, bad) == "rejected"
    assert assembler.rejected_blocks == 1
    assert not assembler.is_complete()


def test_assembler_rejects_unknown_index():
    data = os.urandom(32)
    chunker = FileChunker(block_size=32)
    manifest = chunker.build_manifest("f.bin", data)
    assembler = FileAssembler(manifest)
    assert assembler.add_block(99, data) == "rejected"


def test_assembler_incomplete_raises():
    data = os.urandom(96)
    chunker = FileChunker(block_size=32)
    manifest = chunker.build_manifest("f.bin", data)
    assembler = FileAssembler(manifest)
    blocks = list(chunker.iter_blocks(data))
    assembler.add_block(0, blocks[0][1])
    with pytest.raises(FileTransferError):
        assembler.assemble()


def test_assemble_detects_root_hash_mismatch():
    data = os.urandom(64)
    chunker = FileChunker(block_size=32)
    manifest = chunker.build_manifest("f.bin", data)
    tampered = FileManifest(
        file_id="00" * 32, name=manifest.name, size=manifest.size,
        block_size=manifest.block_size, blocks=manifest.blocks,
    )
    assembler = FileAssembler(tampered)
    for idx, ch in chunker.iter_blocks(data):
        assembler.add_block(idx, ch)
    with pytest.raises(FileTransferError):
        assembler.assemble()


def test_manifest_roundtrip():
    data = os.urandom(100)
    chunker = FileChunker(block_size=64)
    manifest = chunker.build_manifest("rt.bin", data)
    restored = FileManifest.from_dict(manifest.to_dict())
    assert restored.file_id == manifest.file_id
    assert restored.name == manifest.name
    assert [b.to_dict() for b in restored.blocks] == [
        b.to_dict() for b in manifest.blocks
    ]


def test_b64_roundtrip():
    raw = os.urandom(300)
    assert chunk_payload_from_b64(chunk_payload_b64(raw)) == raw
    with pytest.raises(FileTransferError):
        chunk_payload_from_b64("not-base64!!!")


def test_chunk_frame_payload_fields():
    data = os.urandom(64)
    chunker = FileChunker(block_size=32)
    manifest = chunker.build_manifest("p.bin", data)
    payload = make_chunk_frame_payload(manifest, 1, data[32:64])
    assert payload["index"] == 1
    assert payload["file_id"] == manifest.file_id
    assert payload["block_sha256"] == manifest.blocks[1].sha256
    assert chunk_payload_from_b64(payload["data_b64"]) == data[32:64]

    mpayload = make_manifest_payload(manifest)
    assert mpayload["index"] == MANIFEST_INDEX
    assert mpayload["manifest"]["file_id"] == manifest.file_id


def test_default_block_size_sane():
    assert DEFAULT_BLOCK_SIZE == 64 * 1024
