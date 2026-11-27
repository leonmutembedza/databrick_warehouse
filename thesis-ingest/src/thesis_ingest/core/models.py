from dataclasses import dataclass, field
from pathlib import Path
from typing import Any


@dataclass
class DatasetInfo:
    dataset_id: str
    name: str
    modality: str
    source_url: str
    source_version: str | None
    license: str
    access_tier: str = "open"
    citation: str | None = None
    notes: str | None = None


@dataclass
class FilePlan:
    rel_path: str
    url: str | None = None
    sha256: str | None = None
    md5: str | None = None
    size: int | None = None
    role: str = "data"


@dataclass
class RecordPlan:
    source_record_id: str
    subject_id: str | None
    files: list[FilePlan]
    native_format: str = "unknown"
    attrs: dict[str, Any] = field(default_factory=dict)
    modality: str | None = None


@dataclass
class FileResult:
    plan: FilePlan
    path: Path
    size_bytes: int
    sha256: str
    verified: bool | None
    skipped: bool = False


@dataclass
class IngestedRecord:
    plan: RecordPlan
    files: list[FileResult]
    sampling_rate_hz: float | None = None
    duration_s: float | None = None
    channels: list[str] = field(default_factory=list)
    width_px: int | None = None
    height_px: int | None = None
    attrs: dict[str, Any] = field(default_factory=dict)


@dataclass
class RunSummary:
    run_id: str
    expected: int
    ingested: int
    failed: int
    status: str
