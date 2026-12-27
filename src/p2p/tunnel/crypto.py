from __future__ import annotations
import hashlib
import os
from dataclasses import dataclass
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric.x25519 import (
    X25519PrivateKey,
    X25519PublicKey,
)
from cryptography.hazmat.primitives.ciphers.aead import ChaCha20Poly1305
from cryptography.hazmat.primitives.kdf.hkdf import HKDF

KEY_SIZE = 32
NONCE_SIZE = 12  
HKDF_INFO_S2D = b"comnetk-tunnel-v1-s2d"
HKDF_INFO_D2S = b"comnetk-tunnel-v1-d2s"


class TunnelCryptoError(ValueError):
    pass


def generate_x25519_pair() -> tuple[bytes, bytes]:
    priv = X25519PrivateKey.generate()
    priv_raw = priv.private_bytes_raw()
    pub_raw = priv.public_key().public_bytes_raw()
    return priv_raw, pub_raw


def x25519_shared_secret(priv_raw: bytes, pub_raw: bytes) -> bytes:
    priv = X25519PrivateKey.from_private_bytes(priv_raw)
    pub = X25519PublicKey.from_public_bytes(pub_raw)
    return priv.exchange(pub)


def transcript_bytes(
    tunnel_id: bytes,
    path_node_ids: list[bytes],
    e_s_pub: bytes,
    e_d_pub: bytes,
) -> bytes:
    parts = [b"comnetk-tunnel-v1", tunnel_id]
    parts.extend(path_node_ids)
    parts.append(e_s_pub)
    parts.append(e_d_pub)
    return b"|".join(parts)


def transcript_build_bytes(
    tunnel_id: bytes,
    path_node_ids: list[bytes],
    e_s_pub: bytes,
) -> bytes:
    parts = [b"comnetk-tunnel-v1-build", tunnel_id]
    parts.extend(path_node_ids)
    parts.append(e_s_pub)
    return b"|".join(parts)


def transcript_hash(transcript: bytes) -> bytes:
    return hashlib.sha256(transcript).digest()


@dataclass(frozen=True)
class TunnelKeys:
    k_s2d: bytes  
    k_d2s: bytes  


def derive_keys(shared: bytes, transcript: bytes) -> TunnelKeys:
    salt = transcript_hash(transcript)
    k_s2d = HKDF(
        algorithm=hashes.SHA256(), length=KEY_SIZE, salt=salt,
        info=HKDF_INFO_S2D,
    ).derive(shared)
    k_d2s = HKDF(
        algorithm=hashes.SHA256(), length=KEY_SIZE, salt=salt,
        info=HKDF_INFO_D2S,
    ).derive(shared)
    return TunnelKeys(k_s2d=k_s2d, k_d2s=k_d2s)


def nonce_from_counter(counter: int) -> bytes:
    if counter < 0 or counter >= (1 << (8 * NONCE_SIZE)):
        raise TunnelCryptoError(f"Счётчик вне диапазона: {counter}")
    return counter.to_bytes(NONCE_SIZE, "big")


def aead_encrypt(
    key: bytes, nonce: bytes, plaintext: bytes, aad: bytes,
) -> bytes:
    return ChaCha20Poly1305(key).encrypt(nonce, plaintext, aad)


def aead_decrypt(
    key: bytes, nonce: bytes, ciphertext: bytes, aad: bytes,
) -> bytes:
    try:
        return ChaCha20Poly1305(key).decrypt(nonce, ciphertext, aad)
    except Exception as exc:
        raise TunnelCryptoError(f"Расшифровка не удалась: {exc}") from exc


def random_tunnel_id() -> bytes:
    return os.urandom(16)
