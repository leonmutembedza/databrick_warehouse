"""Small local JSON API for the React dashboard."""

from __future__ import annotations

import csv
import gzip
import io
import json
import logging
import math
import os
import re
import threading
import time
from base64 import urlsafe_b64decode
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, quote, unquote, urlsplit
from urllib.request import Request, urlopen
from uuid import UUID

from psycopg import Error as PsycopgError

from thesis_ingest.catalog.db import connect
from thesis_ingest.config import get_settings
from thesis_ingest.storage import make_storage

SOURCES = {"bidmc", "butppg", "vitaldb", "circor", "icbhi", "nih_cxr14"}
logger = logging.getLogger(__name__)
_token_lock = threading.Lock()
_airflow_token = ""
_airflow_token_expiry = 0.0


def airflow_api_root() -> str:
    configured = get_settings().airflow_api_url.rstrip("/")
    return configured.removesuffix("/api/v2")


def airflow_bearer_token() -> str:
    """Get and cache an Airflow 3 JWT until shortly before it expires."""
    global _airflow_token, _airflow_token_expiry
    settings = get_settings()
    if not settings.airflow_password:
        raise RuntimeError("Set AIRFLOW_PASSWORD in .env to authenticate with Airflow.")
    now = time.monotonic()
    with _token_lock:
        if _airflow_token and now < _airflow_token_expiry:
            return _airflow_token
        payload = json.dumps({"username": settings.airflow_username,
                              "password": settings.airflow_password}).encode()
        request = Request(f"{airflow_api_root()}/auth/token", payload,
                          {"Content-Type": "application/json"}, method="POST")
        try:
            with urlopen(request, timeout=10) as response:
                body = json.loads(response.read())
        except (HTTPError, URLError, json.JSONDecodeError) as exc:
            detail = exc.read().decode(errors="replace") if isinstance(exc, HTTPError) else str(exc)
            raise RuntimeError(f"Airflow authentication failed: {detail[:400]}") from exc
        token = body.get("access_token")
        if not isinstance(token, str) or not token:
            raise RuntimeError("Airflow /auth/token response did not contain access_token.")
        # Read JWT expiry when available; use a short refresh window as fallback.
        lifetime = 300
        try:
            part = token.split(".")[1]
            claims = json.loads(urlsafe_b64decode(part + "=" * (-len(part) % 4)))
            lifetime = max(30, int(claims.get("exp", time.time() + 300) - time.time() - 60))
        except (IndexError, ValueError, TypeError, json.JSONDecodeError):
            pass
        _airflow_token = token
        _airflow_token_expiry = now + lifetime
        return token


def _invalidate_airflow_token(token: str) -> None:
    global _airflow_token, _airflow_token_expiry
    with _token_lock:
        if _airflow_token == token:
            _airflow_token = ""
            _airflow_token_expiry = 0.0


def _airflow_json_request(url: str, data: bytes | None = None, method: str | None = None) -> Any:
    """Call the Airflow API, refreshing a cached token once after auth rejection."""
    for attempt in range(2):
        token = airflow_bearer_token()
        request = Request(
            url,
            data=data,
            headers={
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/json",
            },
            method=method or ("POST" if data is not None else "GET"),
        )
        try:
            with urlopen(request, timeout=15) as response:
                return json.loads(response.read())
        except HTTPError as exc:
            if exc.code in (401, 403) and attempt == 0:
                _invalidate_airflow_token(token)
                continue
            detail = exc.read().decode(errors="replace")
            raise RuntimeError(f"Airflow API request failed: {detail[:500]}") from exc
        except URLError as exc:
            raise RuntimeError(f"Airflow API request failed: {exc}") from exc
    raise RuntimeError("Airflow API authentication was rejected after refreshing the token.")


def overview() -> dict[str, Any]:
    settings = get_settings()
    with connect(settings.catalog_dsn) as conn:
        datasets = conn.execute(
            """SELECT d.dataset_id,d.name,d.modality,d.access_tier,d.source_version,
                      count(DISTINCT r.record_pk) FILTER (WHERE left(r.source_record_id,1) <> '_') records,
                      count(f.file_pk) files,coalesce(sum(f.size_bytes),0) bytes,
                      latest.status,latest.files_expected,latest.files_ingested,latest.files_failed,
                      latest.started_at
               FROM catalog.dataset d
               LEFT JOIN catalog.record r ON r.dataset_id=d.dataset_id
               LEFT JOIN catalog.raw_file f ON f.record_pk=r.record_pk
               LEFT JOIN LATERAL (
                   SELECT status,files_expected,files_ingested,files_failed,started_at
                   FROM catalog.ingest_run x WHERE x.dataset_id=d.dataset_id
                   ORDER BY started_at DESC LIMIT 1
               ) latest ON true
               GROUP BY d.dataset_id,d.name,d.modality,d.access_tier,d.source_version,latest.status,latest.files_expected,
                        latest.files_ingested,latest.files_failed,latest.started_at
               ORDER BY d.dataset_id"""
        ).fetchall()
        processing = conn.execute(
            """SELECT dataset_id,layer,status,records_expected,records_processed,records_failed,
                      started_at,processing_version
               FROM catalog.processing_run ORDER BY started_at DESC LIMIT 100"""
        ).fetchall()
        runs = conn.execute(
            """SELECT r.ingest_run_id,d.dataset_id,r.status,r.files_expected,r.files_ingested,r.files_failed,
                      r.started_at,r.finished_at,r.notes
               FROM catalog.ingest_run r JOIN catalog.dataset d USING(dataset_id)
               ORDER BY r.started_at DESC LIMIT 100"""
        ).fetchall()
        failures = conn.execute(
            """SELECT d.dataset_id,f.source_url,f.error,f.failed_at
               FROM catalog.ingest_failure f JOIN catalog.ingest_run r USING(ingest_run_id)
               JOIN catalog.dataset d USING(dataset_id)
               ORDER BY f.failed_at DESC LIMIT 200"""
        ).fetchall()
        files = conn.execute(
            """SELECT dataset_id,source_record_id,source_subject_id,file_role,storage_uri,
                      size_bytes,sha256,native_format,sampling_rate_hz,duration_s
               FROM (
                   SELECT v.*,row_number() OVER (PARTITION BY dataset_id ORDER BY source_record_id,file_role) row_num
                   FROM catalog.v_raw_files v
               ) ranked WHERE row_num <= 250
               ORDER BY dataset_id,source_record_id,file_role"""
        ).fetchall()
        lineage = conn.execute(
            """SELECT d.dataset_id,
                      (SELECT count(*) FROM catalog.record r WHERE r.dataset_id=d.dataset_id AND left(r.source_record_id,1)<>'_') bronze,
                      (SELECT count(DISTINCT s.source_record_id) FROM catalog.silver_record s WHERE s.dataset_id=d.dataset_id AND s.status='complete') silver,
                      (SELECT count(DISTINCT g.source_record_id) FROM catalog.gold_artifact g WHERE g.dataset_id=d.dataset_id) gold,
                      (SELECT count(DISTINCT m.source_record_id) FROM catalog.v_ml_ready_records m WHERE m.dataset_id=d.dataset_id) ml_ready
               FROM catalog.dataset d ORDER BY d.dataset_id"""
        ).fetchall()
        quality_view = conn.execute("SELECT to_regclass('catalog.v_quality_summary')").fetchone()[0]
        quality = []
        if quality_view:
            quality = conn.execute(
                """SELECT dataset_id,layer,metric_name,observations,passed,failed,average_value
                   FROM catalog.v_quality_summary ORDER BY dataset_id,layer,metric_name"""
            ).fetchall()
    def iso(v):
        return v.isoformat() if hasattr(v, "isoformat") else v
    return {
        "datasets": [dict(zip(("id","name","modality","access_tier","version","records","files","bytes","status","expected","ingested","failed","last_run"), [*r[:12], iso(r[12])])) for r in datasets],
        "processing": [dict(zip(("dataset","layer","status","expected","processed","failed","started","version"), [*r[:6], iso(r[6]), r[7]])) for r in processing],
        "runs": [dict(zip(("id","dataset","status","expected","ingested","failed","started","finished","notes"), [*r[:6], iso(r[6]), iso(r[7]), r[8]])) for r in runs],
        "quality": [dict(zip(("dataset","layer","metric","observations","passed","failed","average"), r)) for r in quality],
        "failures": [dict(zip(("dataset","url","error","failed_at"), [*r[:3], iso(r[3])])) for r in failures],
        "files": [dict(zip(("dataset","record","subject","role","uri","bytes","sha256","format","sampling_rate","duration"), r)) for r in files],
        "lineage": [dict(zip(("dataset","bronze","silver","gold","ml_ready"), r)) for r in lineage],
        "config": {"catalog_configured": bool(settings.catalog_dsn), "bronze_root": str(settings.bronze_root),
                   "airflow_api_url": settings.airflow_api_url, "airflow_auth_configured": bool(settings.airflow_password)},
    }


def airflow_trigger(dataset: str) -> dict[str, Any]:
    if dataset not in SOURCES:
        raise ValueError("Unknown dataset")
    settings = get_settings()
    base = settings.airflow_api_url.rstrip("/")
    # Airflow 3's v2 schema requires logical_date to be present; null means
    # this manually triggered run has no scheduled logical timestamp.
    payload = json.dumps({"logical_date": None, "conf": {"dataset": dataset}}).encode()
    return _airflow_json_request(f"{base}/dags/thesis_ingestion/dagRuns", payload, "POST")


def airflow_runs() -> dict[str, Any]:
    url = f"{get_settings().airflow_api_url.rstrip('/')}/dags/thesis_ingestion/dagRuns?limit=100"
    return _airflow_json_request(url)


def airflow_task_instances(run_id: str) -> dict[str, Any]:
    """Return Airflow task states for one run so the dashboard can show DAG progress."""
    encoded_run_id = quote(run_id, safe="")
    url = (
        f"{get_settings().airflow_api_url.rstrip('/')}/dags/thesis_ingestion/"
        f"dagRuns/{encoded_run_id}/taskInstances?limit=100"
    )
    return _airflow_json_request(url)


def dataset_records(dataset_id: str, limit: int = 100, offset: int = 0, search: str = "") -> dict[str, Any]:
    settings = get_settings()
    limit = min(max(limit, 1), 250)
    offset = max(offset, 0)
    with connect(settings.catalog_dsn) as conn:
        dataset = conn.execute(
            "SELECT dataset_id,name,modality,access_tier,source_version FROM catalog.dataset WHERE dataset_id=%s",
            (dataset_id,),
        ).fetchone()
        if not dataset:
            raise ValueError("Dataset not found")
        pattern = f"%{search}%"
        total = conn.execute(
            """SELECT count(*) FROM catalog.record r LEFT JOIN catalog.subject s ON s.subject_pk=r.subject_pk
               WHERE r.dataset_id=%s AND left(r.source_record_id,1)<>'_'
                 AND (%s='' OR r.source_record_id ILIKE %s OR coalesce(s.source_subject_id,'') ILIKE %s)""",
            (dataset_id, search, pattern, pattern),
        ).fetchone()[0]
        records = conn.execute(
            """SELECT r.record_pk,r.source_record_id,s.source_subject_id,r.native_format,r.sampling_rate_hz,
                      r.duration_s,r.width_px,r.height_px,r.modality_attrs,
                      (SELECT count(*) FROM catalog.raw_file f WHERE f.record_pk=r.record_pk) file_count
               FROM catalog.record r LEFT JOIN catalog.subject s ON s.subject_pk=r.subject_pk
               WHERE r.dataset_id=%s AND left(r.source_record_id,1)<>'_'
                 AND (%s='' OR r.source_record_id ILIKE %s OR coalesce(s.source_subject_id,'') ILIKE %s)
               ORDER BY r.source_record_id LIMIT %s OFFSET %s""",
            (dataset_id, search, pattern, pattern, limit, offset),
        ).fetchall()
    return {
        "dataset": dict(zip(("id", "name", "modality", "access_tier", "version"), dataset)),
        "total": total,
        "limit": limit,
        "offset": offset,
        "records": [
            {
                **dict(zip(("id", "subject", "format", "sampling_rate", "duration", "width", "height", "attributes", "file_count"), row[1:])),
                "ohif_study_uid": f"2.25.{row[0]}" if dataset[2] == "image" and row[3] == "png" else None,
            }
            for row in records
        ],
    }


def record_files(dataset_id: str, record_id: str) -> list[dict[str, Any]]:
    with connect(get_settings().catalog_dsn) as conn:
        rows = conn.execute(
            """SELECT file_role,storage_uri,size_bytes,sha256,source_url,source_checksum_verified
               FROM catalog.raw_file f
               JOIN catalog.record r ON r.record_pk=f.record_pk
               WHERE r.dataset_id=%s AND r.source_record_id=%s
               ORDER BY f.file_role,f.storage_uri""",
            (dataset_id, record_id),
        ).fetchall()
    return [dict(zip(("role", "uri", "bytes", "sha256", "source_url", "checksum_verified"), row)) for row in rows]


def _catalog_file_path(dataset_id: str, uri: str) -> tuple[Path, str, str]:
    """Resolve a preview only after confirming that the URI belongs to this catalog dataset."""
    with connect(get_settings().catalog_dsn) as conn:
        row = conn.execute(
            "SELECT native_format,file_role FROM catalog.v_raw_files WHERE dataset_id=%s AND storage_uri=%s",
            (dataset_id, uri),
        ).fetchone()
    if not row:
        raise ValueError("File is not registered for this dataset")
    path = make_storage(get_settings()).path(uri)
    root = get_settings().bronze_root.resolve()
    resolved = path.resolve(strict=True)
    if not resolved.is_relative_to(root):
        raise ValueError("Preview path escapes the configured bronze directory")
    if not resolved.is_file():
        raise ValueError("Catalog file is not a regular file")
    return resolved, row[0], row[1]


def signal_preview(dataset_id: str, record_id: str) -> dict[str, Any]:
    """Return a bounded signal preview as JSON, decoding WFDB or delimited text files."""
    settings = get_settings()
    vital_track: dict[str, str] | None = None
    vital_case: dict[str, str] | None = None
    if dataset_id == "vitaldb":
        match = re.fullmatch(r"case(?P<case>\d+)_(?P<tid>[^/]+)", record_id)
        if not match:
            raise ValueError("VitalDB record ID does not contain its case and track IDs")
        trks_path = settings.bronze_root / "vitaldb" / "meta" / "trks.csv"
        if not trks_path.is_file():
            raise ValueError("VitalDB track manifest is missing at bronze/vitaldb/meta/trks.csv")
        with trks_path.open(newline="", encoding="utf-8-sig", errors="replace") as stream:
            track_rows = csv.DictReader(stream)
            vital_track = next(
                (item for item in track_rows
                 if item.get("caseid") == match.group("case")
                 and item.get("tid") == match.group("tid")
                 and item.get("tname") == "SNUADC/PLETH"),
                None,
            )
        if vital_track is None:
            raise ValueError(f"VitalDB track {match.group('tid')} for case {match.group('case')} is not listed as SNUADC/PLETH in trks.csv")
        cases_path = settings.bronze_root / "vitaldb" / "meta" / "cases.csv"
        if cases_path.is_file():
            with cases_path.open(newline="", encoding="utf-8-sig", errors="replace") as stream:
                case = next((item for item in csv.DictReader(stream)
                             if item.get("caseid") == match.group("case")), None)
            if case:
                visible_fields = ("age", "sex", "height", "weight", "bmi", "asa", "department", "optype", "approach", "ane_type")
                vital_case = {key: case[key] for key in visible_fields if case.get(key) not in (None, "")}
    with connect(settings.catalog_dsn) as conn:
        row = conn.execute(
            """SELECT r.sampling_rate_hz, r.duration_s
               FROM catalog.record r WHERE r.dataset_id=%s AND r.source_record_id=%s""",
            (dataset_id, record_id),
        ).fetchone()
    if not row:
        raise ValueError("Record not found")
    sampling_rate = float(row[0]) if row[0] is not None else None
    files = record_files(dataset_id, record_id)
    resolved: list[tuple[dict[str, Any], Path]] = []
    storage = make_storage(settings)
    root = settings.bronze_root.resolve()
    for file in files:
        try:
            path = storage.path(file["uri"]).resolve(strict=True)
            if not path.is_relative_to(root) or not path.is_file():
                raise ValueError("Catalog file is outside BRONZE_ROOT or is not a regular file")
        except (OSError, ValueError) as exc:
            logger.warning("Skipping unavailable preview file for %s: %s", record_id, exc)
            continue
        resolved.append((file, path))
    header_roles = ("ppg_header", "header", "ecg_header", "acc_header")
    header = next(
        (p for role in header_roles for f, p in resolved
         if f["role"] == role and p.suffix.lower() == ".hea"),
        None,
    )
    if header:
        try:
            import wfdb

            stem = header.with_suffix("")
            desired_samples = min(3000, max(1, int((sampling_rate or 125) * 20)))
            header_tokens = header.read_text(errors="replace").splitlines()[0].split()
            published_samples = int(header_tokens[3]) if len(header_tokens) > 3 else desired_samples
            sample_count = min(desired_samples, max(1, published_samples))
            record = wfdb.rdrecord(str(stem), sampfrom=0, sampto=sample_count, physical=True)
            channels = list(record.sig_name or [f"channel_{i+1}" for i in range(record.n_sig)])[:8]
            matrix = record.p_signal
            fs = float(record.fs)
            samples = [
                {"t": i / fs, **{channels[j]: _finite(matrix[i][j]) for j in range(len(channels))}}
                for i in range(len(matrix))
            ]
            return {"format": "wfdb", "sampling_rate": fs, "channels": channels,
                    "samples": samples, "signal_role": "ppg" if header.suffix.lower() == ".hea" and any(f["role"] == "ppg_header" and p == header for f, p in resolved) else None}
        except Exception as exc:
            raise ValueError(f"Could not decode WFDB signal preview: {exc}") from exc
    candidates = [(f, p) for f, p in resolved
                  if p.suffix.lower() in {".csv", ".gz", ".txt"}
                  and f["role"] in {"waveform", "waveform_csv", "ppg_waveform"}]
    if vital_track:
        # Use the track ID declared by VitalDB's trks.csv, preferring the
        # registered file whose basename carries that ID.
        candidates.sort(key=lambda item: item[1].stem.endswith(vital_track["tid"]), reverse=True)
    signal_file = candidates[0][1] if candidates else None
    if not signal_file:
        raise ValueError("No supported signal waveform file is available for this record")
    with signal_file.open("rb") as probe:
        compressed = probe.read(2) == b"\x1f\x8b"
    opener = gzip.open if compressed else open
    with opener(signal_file, "rt", newline="", errors="replace") as stream:
        reader = csv.reader(stream)
        first = next(reader, None)
        if not first:
            raise ValueError("Signal file is empty")
        def is_number(value: str) -> bool:
            try:
                return math.isfinite(float(value.strip()))
            except (ValueError, AttributeError):
                return False
        has_header = not any(is_number(value) for value in first)
        names = [value.strip() or f"column_{i+1}" for i, value in enumerate(first)] if has_header else [f"channel_{i+1}" for i in range(len(first))]
        first_row = next(reader, None) if has_header else first
        time_col = next((i for i, name in enumerate(names) if name.lower() in {"time", "timestamp", "seconds", "t"}), None)
        if first_row is None:
            return {"format": "csv", "sampling_rate": sampling_rate, "channels": [], "samples": []}
        numeric_candidates = [i for i, value in enumerate(first_row) if is_number(value) and i != time_col]
        if vital_track and numeric_candidates:
            desired_name = vital_track.get("tname", "").strip().lower()
            matching = [i for i in numeric_candidates if names[i].strip().lower() == desired_name]
            # Each VitalDB track response contains the requested waveform. If
            # its CSV column uses a generic label, keep its first value column.
            candidates = matching or numeric_candidates[:1]
        else:
            candidates = numeric_candidates[:8]
        channels = [names[i] for i in candidates]
        rows: list[dict[str, float | None]] = []
        def append_row(values: list[str], index: int) -> None:
            if not values:
                return
            try:
                t = float(values[time_col]) if time_col is not None and time_col < len(values) else index / (sampling_rate or 1)
            except ValueError:
                t = index / (sampling_rate or 1)
            t = _finite(t)
            if t is None:
                t = index / (sampling_rate or 1)
            point: dict[str, float | None] = {"t": t}
            for col, name in zip(candidates, channels):
                point[name] = _finite(float(values[col])) if col < len(values) and is_number(values[col]) else None
            rows.append(point)
        index = 0
        append_row(first_row, index)
        index += 1
        for values in reader:
            append_row(values, index)
            index += 1
            if index >= 12000:
                break
    stride = max(1, math.ceil(len(rows) / 2000))
    result = {"format": "csv.gz" if compressed else "csv", "sampling_rate": sampling_rate,
              "channels": channels, "samples": rows[::stride]}
    if vital_track:
        result["track_id"] = vital_track["tid"]
        result["track_name"] = vital_track["tname"]
        result["case_id"] = vital_track["caseid"]
        result["case_info"] = vital_case or {}
    return result


def _finite(value: float) -> float | None:
    return value if math.isfinite(value) else None


def _record_pk_from_dicom_uid(value: str) -> int | None:
    match = re.fullmatch(r"2\.25\.(\d+)(?:\.1(?:\.1)?)?", value)
    return int(match.group(1)) if match else None


def _dicom_png_record(study_uid: str) -> dict[str, Any] | None:
    record_pk = _record_pk_from_dicom_uid(study_uid)
    if record_pk is None:
        return None
    with connect(get_settings().catalog_dsn) as conn:
        row = conn.execute(
            """SELECT r.dataset_id,r.source_record_id,s.source_subject_id,r.modality_attrs,
                      f.storage_uri
               FROM catalog.record r
               LEFT JOIN catalog.subject s ON s.subject_pk=r.subject_pk
               JOIN catalog.raw_file f ON f.record_pk=r.record_pk AND f.file_role='image'
               WHERE r.record_pk=%s AND r.dataset_id='nih_cxr14' AND r.native_format='png'
               LIMIT 1""",
            (record_pk,),
        ).fetchone()
    if not row:
        return None
    path, _, _ = _catalog_file_path(row[0], row[4])
    from PIL import Image as PILImage

    with PILImage.open(path) as image:
        grayscale = image.convert("L")
        width, height = grayscale.size
        pixels = grayscale.tobytes()
    study_uid = f"2.25.{record_pk}"
    series_uid = f"{study_uid}.1"
    instance_uid = f"{series_uid}.1"
    from pydicom.dataset import FileDataset, FileMetaDataset
    from pydicom.uid import ExplicitVRLittleEndian, SecondaryCaptureImageStorage

    file_meta = FileMetaDataset()
    file_meta.TransferSyntaxUID = ExplicitVRLittleEndian
    file_meta.MediaStorageSOPClassUID = SecondaryCaptureImageStorage
    file_meta.MediaStorageSOPInstanceUID = instance_uid
    dicom = FileDataset(None, {}, file_meta=file_meta, preamble=b"\0" * 128)
    dicom.SOPClassUID = SecondaryCaptureImageStorage
    dicom.SOPInstanceUID = instance_uid
    dicom.StudyInstanceUID = study_uid
    dicom.SeriesInstanceUID = series_uid
    dicom.PatientID = str(row[2] or "")
    dicom.PatientName = ""
    dicom.Modality = "OT"
    dicom.StudyID = str(row[1])[:16]
    dicom.StudyDescription = "NIH Chest X-ray preview"
    dicom.SeriesNumber = 1
    dicom.SeriesDescription = "PNG image rendered as Secondary Capture"
    dicom.InstanceNumber = 1
    dicom.SamplesPerPixel = 1
    dicom.PhotometricInterpretation = "MONOCHROME2"
    dicom.Rows = height
    dicom.Columns = width
    dicom.BitsAllocated = 8
    dicom.BitsStored = 8
    dicom.HighBit = 7
    dicom.PixelRepresentation = 0
    dicom.PixelData = pixels
    dicom.is_little_endian = True
    dicom.is_implicit_VR = False
    buffer = io.BytesIO()
    dicom.save_as(buffer, enforce_file_format=True)
    metadata = {
        "00080016": {"vr": "UI", "Value": [str(SecondaryCaptureImageStorage)]},
        "00080018": {"vr": "UI", "Value": [instance_uid]},
        "00080060": {"vr": "CS", "Value": ["OT"]},
        "00081030": {"vr": "LO", "Value": ["NIH Chest X-ray preview"]},
        "0008103E": {"vr": "LO", "Value": ["PNG image rendered as Secondary Capture"]},
        "00100010": {"vr": "PN", "Value": [{"Alphabetic": ""}]},
        "00100020": {"vr": "LO", "Value": [str(row[2] or "")]},
        "0020000D": {"vr": "UI", "Value": [study_uid]},
        "00200010": {"vr": "SH", "Value": [str(row[1])[:16]]},
        "0020000E": {"vr": "UI", "Value": [series_uid]},
        "00200011": {"vr": "IS", "Value": ["1"]},
        "00200013": {"vr": "IS", "Value": ["1"]},
        "00201206": {"vr": "IS", "Value": ["1"]},
        "00201208": {"vr": "IS", "Value": ["1"]},
        "00201209": {"vr": "IS", "Value": ["1"]},
        "00280002": {"vr": "US", "Value": [1]},
        "00280004": {"vr": "CS", "Value": ["MONOCHROME2"]},
        "00280008": {"vr": "IS", "Value": ["1"]},
        "00280010": {"vr": "US", "Value": [height]},
        "00280011": {"vr": "US", "Value": [width]},
        "00280030": {"vr": "DS", "Value": ["1", "1"]},
        "00280100": {"vr": "US", "Value": [8]},
        "00280101": {"vr": "US", "Value": [8]},
        "00280102": {"vr": "US", "Value": [7]},
        "00280103": {"vr": "US", "Value": [0]},
        "7FE00010": {"vr": "OB", "BulkDataURI": f"/dicom-web/studies/{study_uid}/series/{series_uid}/instances/{instance_uid}/bulkdata/7FE00010"},
    }
    return {"record_pk": record_pk, "record_id": row[1], "patient_id": row[2], "study_uid": study_uid, "series_uid": series_uid, "instance_uid": instance_uid, "width": width, "height": height, "pixels": pixels, "dicom": buffer.getvalue(), "metadata": metadata}


class Handler(BaseHTTPRequestHandler):
    @staticmethod
    def _json_default(value: Any) -> Any:
        if isinstance(value, Decimal):
            return int(value) if value == value.to_integral_value() else float(value)
        if isinstance(value, UUID):
            return str(value)
        if hasattr(value, "isoformat"):
            return value.isoformat()
        raise TypeError(f"Cannot serialize {type(value).__name__} to JSON")

    def _send(self, status: int, body: Any) -> None:
        data = json.dumps(body, default=self._json_default).encode()
        try:
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
        except (BrokenPipeError, ConnectionResetError):
            # Browsers and Vite may close a request during reload/navigation.
            # The client is gone, so there is no error response to send.
            return

    def _send_bytes(self, status: int, body: bytes, content_type: str) -> None:
        try:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Access-Control-Allow-Origin", self._cors_origin())
            self.send_header("Access-Control-Allow-Methods", "GET, OPTIONS")
            self.send_header("Access-Control-Allow-Headers", "Accept, Content-Type, Range")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.end_headers()
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            return

    def _cors_origin(self) -> str:
        origin = self.headers.get("Origin", "")
        return origin if origin in {"http://localhost:3000", "http://127.0.0.1:3000"} else "null"

    def _send_dicomweb(self, status: int, body: Any) -> None:
        self._send_bytes(status, json.dumps(body, separators=(",", ":")).encode(), "application/dicom+json; charset=utf-8")

    def _handle_dicomweb(self, parsed: Any) -> None:
        parts = [unquote(part) for part in parsed.path.split("/") if part]
        params = parse_qs(parsed.query)
        if len(parts) == 2 and parts[1] == "studies":
            requested_uid = params.get("StudyInstanceUID", [""])[0]
            if not requested_uid:
                self._send_dicomweb(200, [])
                return
            image = _dicom_png_record(requested_uid)
            self._send_dicomweb(200, [image["metadata"]] if image else [])
            return
        if len(parts) < 3 or parts[1] != "studies":
            self._send_dicomweb(404, [])
            return
        image = _dicom_png_record(parts[2])
        if not image:
            self._send_dicomweb(404, [])
            return
        if len(parts) == 4 and parts[3] == "metadata":
            self._send_dicomweb(200, [image["metadata"]])
            return
        if len(parts) == 4 and parts[3] == "series":
            series = {**image["metadata"], "0020000E": {"vr": "UI", "Value": [image["series_uid"]]}}
            self._send_dicomweb(200, [series])
            return
        if len(parts) == 6 and parts[3] == "series" and parts[5] == "instances":
            self._send_dicomweb(200, [image["metadata"]])
            return
        if len(parts) == 7 and parts[3] == "series" and parts[5] == "instances" and parts[6] == image["instance_uid"]:
            self._send_bytes(200, image["dicom"], "application/dicom")
            return
        if len(parts) == 8 and parts[3] == "series" and parts[5] == "instances" and parts[6] == image["instance_uid"] and parts[7] == "metadata":
            self._send_dicomweb(200, [image["metadata"]])
            return
        if len(parts) == 9 and parts[3] == "series" and parts[5] == "instances" and parts[6] == image["instance_uid"]:
            if parts[7] == "frames" and parts[8] == "1":
                boundary = "thesisFrameBoundary"
                location = f"/dicom-web/studies/{image['study_uid']}/series/{image['series_uid']}/instances/{image['instance_uid']}/frames/1"
                payload = (f"--{boundary}\r\nContent-Type: application/octet-stream\r\nContent-Location: {location}\r\n\r\n".encode()
                           + image["pixels"] + f"\r\n--{boundary}--\r\n".encode())
                self._send_bytes(200, payload, f'multipart/related; type="application/octet-stream"; boundary="{boundary}"')
                return
            if parts[7] == "bulkdata" and parts[8] == "7FE00010":
                self._send_bytes(200, image["pixels"], "application/octet-stream")
                return
        self._send_dicomweb(404, [])

    def _send_preview_file(self, path: Path) -> None:
        suffix = path.suffix.lower()
        content_type = {".png": "image/png", ".wav": "audio/wav", ".hea": "text/plain; charset=utf-8", ".txt": "text/plain; charset=utf-8", ".csv": "text/csv; charset=utf-8"}.get(suffix)
        if not content_type:
            self._send(415, {"error": "Dashboard preview supports PNG, WAV, CSV, TXT and WFDB header files."})
            return
        size = path.stat().st_size
        range_header = self.headers.get("Range")
        start, end, status = 0, size - 1, 200
        if range_header and range_header.startswith("bytes="):
            try:
                first, last = range_header[6:].split("-", 1)
                start = int(first) if first else max(0, size - int(last))
                end = int(last) + start if first and last else size - 1
                end = min(end, size - 1)
                if start < 0 or start >= size or end < start:
                    raise ValueError
                status = 206
            except ValueError:
                self.send_response(416)
                self.send_header("Content-Range", f"bytes */{size}")
                self.end_headers()
                return
        length = max(0, end - start + 1)
        try:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(length))
            self.send_header("Accept-Ranges", "bytes")
            self.send_header("Cache-Control", "private, max-age=60")
            self.send_header("X-Content-Type-Options", "nosniff")
            if status == 206:
                self.send_header("Content-Range", f"bytes {start}-{end}/{size}")
            self.end_headers()
            with path.open("rb") as stream:
                stream.seek(start)
                remaining = length
                while remaining:
                    chunk = stream.read(min(64 * 1024, remaining))
                    if not chunk:
                        break
                    self.wfile.write(chunk)
                    remaining -= len(chunk)
        except (BrokenPipeError, ConnectionResetError):
            return

    def do_GET(self) -> None:
        parsed = urlsplit(self.path)
        query = parse_qs(parsed.query)
        if parsed.path.startswith("/dicom-web/") or parsed.path == "/dicom-web":
            try:
                self._handle_dicomweb(parsed)
            except (PsycopgError, OSError, ValueError) as exc:
                logger.exception("Local DICOMweb image request failed")
                self._send_dicomweb(500, {"error": str(exc)})
        elif parsed.path == "/api/health":
            self._send(200, {"ok": True})
        elif parsed.path.startswith("/api/airflow/runs/") and parsed.path.endswith("/tasks"):
            try:
                run_id = unquote(parsed.path.removeprefix("/api/airflow/runs/").removesuffix("/tasks").strip("/"))
                if not run_id:
                    raise ValueError("DAG run ID is required")
                self._send(200, airflow_task_instances(run_id))
            except (RuntimeError, OSError, json.JSONDecodeError, ValueError) as exc:
                self._send(503, {"error": str(exc)})
        elif parsed.path == "/api/airflow/runs":
            try:
                self._send(200, airflow_runs())
            except (RuntimeError, OSError, json.JSONDecodeError) as exc:
                self._send(503, {"error": str(exc)})
        elif parsed.path == "/api/overview":
            try:
                payload = overview()
            except (PsycopgError, ValueError, OSError) as exc:
                self._send(503, {"error": str(exc)})
            else:
                self._send(200, payload)
        elif parsed.path.startswith("/api/datasets/"):
            parts = [unquote(part) for part in parsed.path.split("/") if part]
            try:
                if len(parts) == 4 and parts[3] == "records":
                    limit = int(query.get("limit", ["100"])[0])
                    offset = int(query.get("offset", ["0"])[0])
                    search = query.get("q", [""])[0][:120]
                    self._send(200, dataset_records(parts[2], limit, offset, search))
                elif len(parts) == 6 and parts[3] == "records" and parts[5] == "files":
                    self._send(200, {"files": record_files(parts[2], parts[4])})
                else:
                    self._send(404, {"error": "Not found"})
            except (PsycopgError, OSError) as exc:
                self._send(503, {"error": str(exc)})
            except (ValueError, IndexError) as exc:
                self._send(400, {"error": str(exc)})
        elif parsed.path == "/api/preview/file":
            try:
                dataset_id = query.get("dataset", [""])[0]
                uri = query.get("uri", [""])[0]
                path, _, _ = _catalog_file_path(dataset_id, uri)
                self._send_preview_file(path)
            except (PsycopgError, OSError):
                logger.exception("Dataset preview file lookup failed")
                self._send(404, {"error": "Preview file is unavailable"})
            except ValueError as exc:
                self._send(400, {"error": str(exc)})
        elif parsed.path == "/api/preview/signal":
            try:
                self._send(200, signal_preview(query.get("dataset", [""])[0], query.get("record", [""])[0]))
            except (PsycopgError, OSError) as exc:
                self._send(503, {"error": str(exc)})
            except (ValueError, ImportError) as exc:
                self._send(422, {"error": str(exc)})
        else:
            self._send(404, {"error": "Not found"})

    def do_POST(self) -> None:
        if self.path != "/api/airflow/runs":
            self._send(404, {"error": "Not found"})
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
            body = json.loads(self.rfile.read(length))
            self._send(201, airflow_trigger(str(body.get("dataset", ""))))
        except (ValueError, RuntimeError, json.JSONDecodeError) as exc:
            self._send(400, {"error": str(exc)})

    def do_OPTIONS(self) -> None:
        self.send_response(204)
        self.send_header("Access-Control-Allow-Origin", self._cors_origin())
        self.send_header("Access-Control-Allow-Methods", "GET, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Accept, Content-Type, Range")
        self.send_header("Access-Control-Max-Age", "600")
        self.end_headers()

    def log_message(self, fmt: str, *args: Any) -> None:
        if os.getenv("DASHBOARD_DEBUG"):
            super().log_message(fmt, *args)


def main() -> None:
    address = os.getenv("DASHBOARD_API_HOST", "127.0.0.1")
    port = int(os.getenv("DASHBOARD_API_PORT", "8000"))
    print(f"Dashboard API listening on http://{address}:{port}")
    ThreadingHTTPServer((address, port), Handler).serve_forever()


if __name__ == "__main__":
    main()
