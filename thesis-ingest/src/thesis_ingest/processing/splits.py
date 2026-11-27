import hashlib


def subject_split(subject_id: str | None, version: str = "v1") -> str:
    """Assign a deterministic subject-level split without using record data."""
    key = f"{version}:{subject_id or 'unknown'}".encode()
    bucket = int.from_bytes(hashlib.sha256(key).digest()[:4], "big") % 100
    if bucket < 70:
        return "train"
    if bucket < 85:
        return "validation"
    return "test"
