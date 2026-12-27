from __future__ import annotations
import pytest
from p2p.tunnel.crypto import (
    aead_decrypt,
    aead_encrypt,
    derive_keys,
    generate_x25519_pair,
    nonce_from_counter,
    transcript_build_bytes,
    transcript_bytes,
    x25519_shared_secret,
    TunnelCryptoError,
)


class TestX25519:
    def test_shared_secret_symmetric(self) -> None:
        priv_a, pub_a = generate_x25519_pair()
        priv_b, pub_b = generate_x25519_pair()
        assert x25519_shared_secret(priv_a, pub_b) == \
            x25519_shared_secret(priv_b, pub_a)

    def test_keys_differ_between_pairs(self) -> None:
        priv_a, pub_a = generate_x25519_pair()
        _, pub_b = generate_x25519_pair()
        _, pub_c = generate_x25519_pair()
        assert x25519_shared_secret(priv_a, pub_b) != \
            x25519_shared_secret(priv_a, pub_c)


class TestKeyDerivation:
    def test_derive_keys_deterministic(self) -> None:
        shared = b"\x11" * 32
        transcript = b"transcript-1"
        k1 = derive_keys(shared, transcript)
        k2 = derive_keys(shared, transcript)
        assert k1.k_s2d == k2.k_s2d
        assert k1.k_d2s == k2.k_d2s

    def test_direction_keys_differ(self) -> None:
        keys = derive_keys(b"\x22" * 32, b"t")
        assert keys.k_s2d != keys.k_d2s

    def test_different_transcript_different_keys(self) -> None:
        shared = b"\x33" * 32
        k1 = derive_keys(shared, b"transcript-a")
        k2 = derive_keys(shared, b"transcript-b")
        assert k1.k_s2d != k2.k_s2d


class TestAead:
    def test_encrypt_decrypt_roundtrip(self) -> None:
        key = b"\x44" * 32
        nonce = nonce_from_counter(1)
        plaintext = b"secret message"
        aad = b"tunnel-id"
        ct = aead_encrypt(key, nonce, plaintext, aad)
        assert ct != plaintext
        assert aead_decrypt(key, nonce, ct, aad) == plaintext

    def test_wrong_key_rejected(self) -> None:
        key = b"\x44" * 32
        wrong = b"\x55" * 32
        nonce = nonce_from_counter(1)
        ct = aead_encrypt(key, nonce, b"data", b"aad")
        with pytest.raises(TunnelCryptoError):
            aead_decrypt(wrong, nonce, ct, b"aad")

    def test_tampered_ciphertext_rejected(self) -> None:
        key = b"\x44" * 32
        nonce = nonce_from_counter(1)
        ct = bytearray(aead_encrypt(key, nonce, b"data", b"aad"))
        ct[0] ^= 0xFF
        with pytest.raises(TunnelCryptoError):
            aead_decrypt(key, nonce, bytes(ct), b"aad")

    def test_wrong_aad_rejected(self) -> None:
        key = b"\x44" * 32
        nonce = nonce_from_counter(1)
        ct = aead_encrypt(key, nonce, b"data", b"aad-1")
        with pytest.raises(TunnelCryptoError):
            aead_decrypt(key, nonce, ct, b"aad-2")

    def test_nonce_from_counter(self) -> None:
        assert nonce_from_counter(0) == b"\x00" * 12
        assert nonce_from_counter(1) == (1).to_bytes(12, "big")
        with pytest.raises(TunnelCryptoError):
            nonce_from_counter(-1)


class TestTranscripts:
    def test_build_and_full_transcripts_differ(self) -> None:
        tid = b"\x01" * 16
        path = [b"\x02" * 32, b"\x03" * 32]
        e_s = b"\x04" * 32
        e_d = b"\x05" * 32
        build = transcript_build_bytes(tid, path, e_s)
        full = transcript_bytes(tid, path, e_s, e_d)
        assert build != full
        assert b"build" in build

    def test_transcript_depends_on_path_order(self) -> None:
        tid = b"\x01" * 16
        a, b = b"\x02" * 32, b"\x03" * 32
        e_s = b"\x04" * 32
        t1 = transcript_build_bytes(tid, [a, b], e_s)
        t2 = transcript_build_bytes(tid, [b, a], e_s)
        assert t1 != t2
