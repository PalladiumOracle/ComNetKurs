from __future__ import annotations
import hashlib
import logging
import shutil
from datetime import datetime, timedelta, timezone
from pathlib import Path
from dataclasses import dataclass

from cryptography import x509
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ed25519
from cryptography.x509.oid import NameOID

from p2p.identity.ca import ensure_ca

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class Identity:
    private_key: ed25519.Ed25519PrivateKey
    public_key_bytes: bytes
    node_id: bytes
    node_id_hex: str

    def sign(self, data: bytes) -> bytes:
        return self.private_key.sign(data)

    @staticmethod
    def verify(public_key_bytes: bytes, signature: bytes, data: bytes) -> bool:
        try:
            pub = ed25519.Ed25519PublicKey.from_public_bytes(public_key_bytes)
            pub.verify(signature, data)
            return True
        except Exception:
            return False


def compute_node_id(public_key_bytes: bytes) -> bytes:
    return hashlib.sha256(public_key_bytes).digest()


def load_or_create_identity(state_dir: str | Path) -> Identity:
    state_dir = Path(state_dir)
    state_dir.mkdir(parents=True, exist_ok=True)

    key_path = state_dir / "identity.key"
    pub_path = state_dir / "identity.pub"

    if key_path.exists() and pub_path.exists():
        logger.info("Загрузка существующей идентичности из %s", state_dir)
        private_key = serialization.load_pem_private_key(
            key_path.read_bytes(), password=None
        )
        public_key_bytes = pub_path.read_bytes()
    else:
        logger.info("Создание новой идентичности в %s", state_dir)
        private_key = ed25519.Ed25519PrivateKey.generate()
        public_key = private_key.public_key()
        public_key_bytes = public_key.public_bytes(
            encoding=serialization.Encoding.Raw,
            format=serialization.PublicFormat.Raw,
        )
        key_path.write_bytes(private_key.private_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PrivateFormat.PKCS8,
            encryption_algorithm=serialization.NoEncryption(),
        ))
        pub_path.write_bytes(public_key_bytes)
        try:
            key_path.chmod(0o600)
        except Exception:
            pass

    node_id = compute_node_id(public_key_bytes)
    node_id_hex = node_id.hex()
    logger.info("NodeID: %s", node_id_hex)
    return Identity(
        private_key=private_key,
        public_key_bytes=public_key_bytes,
        node_id=node_id,
        node_id_hex=node_id_hex,
    )


def create_certificate(
    identity: Identity, cert_dir: str | Path, ca_dir: str | Path | None = None,
) -> tuple[Path, Path]:
    cert_dir = Path(cert_dir)
    cert_dir.mkdir(parents=True, exist_ok=True)
    if ca_dir is None:
        ca_dir = cert_dir.parent.parent / "ca"

    ca_cert_path, ca_key_path = ensure_ca(ca_dir)
    shutil.copyfile(ca_cert_path, cert_dir / "ca_cert.pem")

    cert_path = cert_dir / "cert.pem"
    key_path = cert_dir / "key.pem"
    if cert_path.exists() and key_path.exists():
        return cert_path, key_path

    pub_key = ed25519.Ed25519PublicKey.from_public_bytes(identity.public_key_bytes)
    ca_cert = x509.load_pem_x509_certificate(ca_cert_path.read_bytes())
    ca_key = serialization.load_pem_private_key(ca_key_path.read_bytes(), password=None)

    subject = x509.Name([
        x509.NameAttribute(NameOID.COMMON_NAME, identity.node_id_hex[:16]),
    ])
    san = x509.SubjectAlternativeName([
        x509.DNSName(f"node-{identity.node_id_hex}"),
    ])
    cert = (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(ca_cert.subject)
        .public_key(pub_key)
        .serial_number(x509.random_serial_number())
        .not_valid_before(datetime.now(timezone.utc) - timedelta(minutes=1))
        .not_valid_after(datetime.now(timezone.utc) + timedelta(days=365))
        .add_extension(san, critical=False)
        .add_extension(
            x509.SubjectKeyIdentifier.from_public_key(pub_key),
            critical=False,
        )
        .add_extension(
            x509.AuthorityKeyIdentifier.from_issuer_public_key(ca_key.public_key()),
            critical=False,
        )
        .sign(ca_key, None)
    )
    cert_path.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    key_path.write_bytes(identity.private_key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    ))
    return cert_path, key_path
