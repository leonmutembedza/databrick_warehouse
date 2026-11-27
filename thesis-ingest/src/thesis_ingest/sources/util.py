import csv
import math
import struct
from pathlib import Path
from typing import Any


def parse_wfdb_header(path: Path) -> dict[str, Any]:
    lines = [x.strip() for x in path.read_text(errors="replace").splitlines() if x.strip() and not x.lstrip().startswith("#")]
    first = lines[0].split()
    n_sig = int(first[1]); fs = float(first[2].split("/")[0]); n_samples = int(first[3]) if len(first) > 3 else 0
    channels = [line.split()[8] if len(line.split()) > 8 else "" for line in lines[1:1 + n_sig]]
    return {"sampling_rate_hz": fs, "n_samples": n_samples, "duration_s": n_samples / fs if fs else None, "channels": channels}


def read_wav_header(path: Path) -> dict[str, Any]:
    import wave
    with wave.open(str(path), "rb") as w:
        return {"sampling_rate_hz": w.getframerate(), "duration_s": w.getnframes() / w.getframerate(), "channels": [f"ch{i+1}" for i in range(w.getnchannels())], "sample_width": w.getsampwidth()}


def read_png_header(path: Path) -> dict[str, Any]:
    with path.open("rb") as f:
        if f.read(8) != b"\x89PNG\r\n\x1a\n": raise ValueError("invalid PNG signature")
        if struct.unpack(">I", f.read(4))[0] != 13 or f.read(4) != b"IHDR": raise ValueError("missing PNG IHDR")
        width, height, depth, colour = struct.unpack(">IIBB", f.read(10))
    return {"width_px": width, "height_px": height, "bit_depth": depth, "color_type": colour}


def read_csv(path: Path) -> list[dict[str, str]]:
    with path.open(newline="", encoding="utf-8-sig", errors="replace") as f:
        return list(csv.DictReader(f))


def jsonable(value: Any) -> Any:
    if isinstance(value, Path): return str(value)
    if isinstance(value, dict): return {str(k): jsonable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)): return [jsonable(v) for v in value]
    if isinstance(value, set): return sorted(jsonable(v) for v in value)
    if isinstance(value, float) and not math.isfinite(value): return None
    try:
        return value.item()
    except AttributeError:
        return value
