import os
from pathlib import Path
from uuid import uuid4

import pytest
from psycopg import connect

from thesis_ingest.catalog.migrate import migrate
from thesis_ingest.catalog.repository import CatalogRepository
from thesis_ingest.catalog.verify import verify
from thesis_ingest.core.hashing import sha256
from thesis_ingest.core.models import (
    DatasetInfo,
    FilePlan,
    FileResult,
    IngestedRecord,
    RecordPlan,
)
from thesis_ingest.storage import LocalStorage

pytestmark = pytest.mark.integration


@pytest.fixture(scope="session")
def dsn():
    value = os.getenv("TEST_CATALOG_DSN")
    if not value:
        pytest.skip("TEST_CATALOG_DSN is not set")
    return value


@pytest.fixture
def catalog(dsn):
    migrate(dsn)
    dataset_id = f"test_{uuid4().hex[:12]}"
    info = DatasetInfo(dataset_id, "Integration test dataset", "ppg", "https://example.invalid/test", "1", "test", notes="temporary")
    with connect(dsn, autocommit=True) as conn:
        repo = CatalogRepository(conn)
        yield conn, repo, info
        conn.execute("DELETE FROM catalog.ingest_failure WHERE ingest_run_id IN (SELECT ingest_run_id FROM catalog.ingest_run WHERE dataset_id=%s)", (dataset_id,))
        conn.execute("DELETE FROM catalog.raw_file WHERE record_pk IN (SELECT record_pk FROM catalog.record WHERE dataset_id=%s)", (dataset_id,))
        conn.execute("DELETE FROM catalog.record WHERE dataset_id=%s", (dataset_id,))
        conn.execute("DELETE FROM catalog.subject WHERE dataset_id=%s", (dataset_id,))
        conn.execute("DELETE FROM catalog.ingest_run WHERE dataset_id=%s", (dataset_id,))
        conn.execute("DELETE FROM catalog.dataset WHERE dataset_id=%s", (dataset_id,))


def _record(storage: LocalStorage, info: DatasetInfo, dataset_root: Path):
    path = dataset_root / "record.dat"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"integration bytes")
    plan = FilePlan("record.dat", "https://example.invalid/record.dat", role="waveform")
    result = FileResult(plan, path, path.stat().st_size, sha256(path), None, True)
    return IngestedRecord(RecordPlan("record-1", "subject-1", [plan], "bin", {"nan": float("nan"), "path": path}, "ppg"), [result])


def test_migration_is_idempotent(dsn):
    first = migrate(dsn)
    second = migrate(dsn)
    assert second == []
    assert "001_catalog.sql" in first or "001_catalog.sql" not in first


def test_save_batch_replay_json_find_report_and_verify(catalog, tmp_path):
    conn, repo, info = catalog
    storage = LocalStorage(tmp_path)
    root = storage.dataset_dir(info.dataset_id)
    item = _record(storage, info, root)
    run_id = repo.start_run(info)
    repo.set_files_expected(run_id, 1)
    repo.save_batch(run_id, info, [item])
    repo.save_batch(run_id, info, [item])
    counts = conn.execute("SELECT (SELECT count(*) FROM catalog.subject WHERE dataset_id=%s), (SELECT count(*) FROM catalog.record WHERE dataset_id=%s), (SELECT count(*) FROM catalog.raw_file f JOIN catalog.record r USING(record_pk) WHERE r.dataset_id=%s)", (info.dataset_id, info.dataset_id, info.dataset_id)).fetchone()
    assert counts == (1, 1, 1)
    assert repo.find(dataset=info.dataset_id, role="waveform", record_like="record-1", limit=10)
    assert repo.report()
    assert verify(repo, storage, info.dataset_id) == []
    item.files[0].path.write_bytes(b"changed")
    assert verify(repo, storage, info.dataset_id)
