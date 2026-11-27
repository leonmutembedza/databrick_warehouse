import csv
import math
from pathlib import Path

import wfdb


def process_record(bronze_root: Path, record_id: str, silver_root: Path, window_s: float = 10.0) -> dict:
    """Convert one BIDMC WFDB waveform into a canonical CSV artifact."""
    header = bronze_root / "bidmc" / f"{record_id}.hea"
    if not header.exists():
        raise FileNotFoundError(header)
    record = wfdb.rdrecord(str(header.with_suffix("")), physical=False)
    signal = record.d_signal
    if signal is None or signal.ndim != 2:
        raise ValueError(f"{record_id}: waveform is not a 2-D signal")
    fs = float(record.fs)
    if fs <= 0:
        raise ValueError(f"{record_id}: invalid sampling rate {fs}")
    channels = list(record.sig_name)
    invalid = sum(not math.isfinite(float(value)) for row in signal for value in row)
    output = silver_root / "bidmc" / "signals" / f"{record_id}.csv"
    output.parent.mkdir(parents=True, exist_ok=True)
    tmp = output.with_suffix(".csv.part")
    with tmp.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(["timestamp_s", *channels])
        for index, row in enumerate(signal):
            writer.writerow([index / fs, *[int(value) for value in row]])
    tmp.replace(output)
    return {
        "source_record_id": record_id,
        "silver_uri": f"silver://bidmc/signals/{record_id}.csv",
        "sampling_rate_hz": fs,
        "n_samples": int(signal.shape[0]),
        "duration_s": float(signal.shape[0] / fs),
        "channels": channels,
        "quality_flags": {"invalid_values": invalid, "valid": invalid == 0},
        "window_samples": max(1, round(fs * window_s)),
    }


def make_gold_windows(silver_root: Path, gold_root: Path, record_id: str, window_s: float = 10.0) -> dict:
    """Create fixed-length BIDMC CSV windows from a silver signal CSV."""
    source = silver_root / "bidmc" / "signals" / f"{record_id}.csv"
    if not source.exists():
        raise FileNotFoundError(source)
    with source.open(newline="", encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    if not rows:
        raise ValueError(f"{record_id}: silver signal is empty")
    fs = 1.0 / (float(rows[1]["timestamp_s"]) - float(rows[0]["timestamp_s"])) if len(rows) > 1 else 125.0
    size = max(1, round(fs * window_s))
    output = gold_root / "bidmc" / "windows" / f"{record_id}.csv"
    output.parent.mkdir(parents=True, exist_ok=True)
    tmp = output.with_suffix(".csv.part")
    with tmp.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(["window_index", "start_s", "end_s", "n_samples", "source_record_id"])
        for index, start in enumerate(range(0, len(rows) - size + 1, size)):
            writer.writerow([index, rows[start]["timestamp_s"], rows[start + size - 1]["timestamp_s"], size, record_id])
    tmp.replace(output)
    return {"source_record_id": record_id, "gold_uri": f"gold://bidmc/windows/{record_id}.csv", "n_windows": len(rows) // size}
