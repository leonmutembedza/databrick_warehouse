import hashlib
from pathlib import Path


def digest(path: Path, algorithm: str) -> str:
    h = hashlib.new(algorithm)
    with path.open("rb") as f:
        for block in iter(lambda: f.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def sha256(path: Path) -> str:
    return digest(path, "sha256")


def md5(path: Path) -> str:
    return digest(path, "md5")
