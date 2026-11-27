import logging

import httpx
import typer

from thesis_ingest.catalog.db import connect
from thesis_ingest.catalog.migrate import migrate
from thesis_ingest.catalog.repository import CatalogRepository
from thesis_ingest.catalog.verify import verify
from thesis_ingest.config import get_settings
from thesis_ingest.processing.bidmc import make_gold_windows, process_record
from thesis_ingest.processing.manifest import write_jsonl
from thesis_ingest.processing.splits import subject_split
from thesis_ingest.sources.base import IngestContext
from thesis_ingest.sources.registry import make, names
from thesis_ingest.storage import make_storage

app = typer.Typer()
db_app = typer.Typer(); app.add_typer(db_app, name="db")


def _format_bytes(value) -> str:
    size = float(value or 0)
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if size < 1024 or unit == "TiB":
            return f"{size:.1f} {unit}" if unit != "B" else f"{int(size)} B"
        size /= 1024
    return f"{size:.1f} TiB"


def _report_table(rows) -> str:
    headers = ("DATASET", "RECORDS", "FILES", "BYTES", "RUN STATUS", "EXPECTED", "INGESTED", "FAILED")
    values = []
    for row in rows:
        values.append((
            str(row[0]), str(row[1]), str(row[2]), _format_bytes(row[3]),
            str(row[4] or "-"), str(row[5] if row[5] is not None else "-"),
            str(row[6] if row[6] is not None else "-"), str(row[7] if row[7] is not None else "-"),
        ))
    widths = [max(len(headers[i]), *(len(row[i]) for row in values)) for i in range(len(headers))]
    line = "+-" + "-+-".join("-" * width for width in widths) + "-+"
    output = [line, "| " + " | ".join(headers[i].ljust(widths[i]) for i in range(len(headers))) + " |", line]
    for row in values:
        output.append("| " + " | ".join(row[i].rjust(widths[i]) if i > 0 else row[i].ljust(widths[i]) for i in range(len(headers))) + " |")
    output.append(line)
    return "\n".join(output)

@db_app.command("migrate")
def db_migrate():
    for name in migrate(get_settings().catalog_dsn): typer.echo(name)

@db_app.command("ping")
def db_ping():
    try:
        with connect(get_settings().catalog_dsn) as conn:
            typer.echo(conn.execute("SELECT version()").fetchone()[0])
    except Exception as exc:
        message = str(exc)
        if "getaddrinfo" in message: message = "catalog DNS lookup failed; check the Aiven service hostname and state"
        elif "password" in message or "authentication" in message: message = "catalog authentication failed; check CATALOG_DSN credentials"
        elif "ssl" in message.lower(): message = "catalog TLS connection failed; check sslmode/sslrootcert in CATALOG_DSN"
        raise typer.BadParameter(message) from exc

@app.command("list")
def list_sources():
    for name in names():
        source = make(name); typer.echo(f"{name}\t{source.info.access_tier}\t{source.info.notes or ''}")

@app.command("verify")
def verify_files(source: str, sample: int | None = None):
    settings = get_settings()
    with connect(settings.catalog_dsn) as conn:
        problems = verify(CatalogRepository(conn), make_storage(settings), source, sample)
    for problem in problems: typer.echo(problem, err=True)
    if problems: raise typer.Exit(1)

@app.command()
def report():
    with connect(get_settings().catalog_dsn) as conn:
        rows = CatalogRepository(conn).report()
    typer.echo(_report_table(rows) if rows else "No datasets found.")

@app.command("process-silver")
def process_silver(dataset: str, version: str = "v1", limit: int | None = None):
    """Create an idempotent silver manifest for completed bronze records."""
    settings = get_settings()
    output = settings.silver_root / dataset / f"records-{version}.jsonl"
    with connect(settings.catalog_dsn) as conn:
        repo = CatalogRepository(conn)
        candidates = repo.processing_candidates(dataset, version)
        if dataset == "bidmc":
            candidates = [
                row for row in candidates
                if not (settings.silver_root / "bidmc" / "signals" / f"{row[0]}.csv").exists()
            ]
        else:
            candidates = [row for row in candidates if row[4] is None]
        if limit is not None:
            candidates = candidates[:limit]
        run_id = repo.start_processing(dataset, "silver", version)
        rows = []
        for row in candidates:
            metadata = {
                "dataset_id": dataset,
                "source_record_id": row[0],
                "subject_id": row[1],
                "bronze_uri": row[3],
                "silver_uri": f"silver://{dataset}/records/{row[0]}-{version}.json",
                "modality_attrs": row[2] or {},
                "processing_version": version,
            }
            if dataset == "bidmc" and not row[0].startswith("_"):
                metadata.update(process_record(settings.bronze_root, row[0], settings.silver_root))
            rows.append(metadata)
        write_jsonl(output, rows)
        repo.save_silver_manifest(run_id, dataset, version, rows)
        repo.finish_processing(run_id, "succeeded", len(rows), len(rows))
    typer.echo(f"silver: {dataset}, {len(rows)} records, {output}")

@app.command("process-gold")
def process_gold(dataset: str, version: str = "v1", limit: int | None = None):
    """Create an idempotent gold manifest from completed silver records."""
    settings = get_settings()
    output = settings.gold_root / dataset / f"records-{version}.jsonl"
    with connect(settings.catalog_dsn) as conn:
        repo = CatalogRepository(conn)
        candidates = repo.gold_candidates(dataset, version)
        if limit is not None:
            candidates = candidates[:limit]
        run_id = repo.start_processing(dataset, "gold", version)
        rows = []
        for row in candidates:
            metadata = {
                "dataset_id": dataset,
                "source_record_id": row[0],
                "silver_uri": row[1],
                "gold_uri": f"gold://{dataset}/records/{row[0]}-{version}.json",
                "feature_version": version,
                "labels": {},
                "feature_schema": {"status": "manifest_only"},
                "split": subject_split(row[3], version),
            }
            if dataset == "bidmc" and not row[0].startswith("_"):
                metadata.update(make_gold_windows(settings.silver_root, settings.gold_root, row[0]))
                metadata["feature_schema"] = {"type": "fixed_windows", "window_s": 10.0}
            rows.append(metadata)
        write_jsonl(output, rows)
        repo.save_gold_manifest(run_id, dataset, version, rows)
        repo.finish_processing(run_id, "succeeded", len(rows), len(rows))
    typer.echo(f"gold: {dataset}, {len(rows)} records, {output}")

@app.command("processing-report")
def processing_report(dataset: str | None = None):
    """Show silver/gold processing runs and completion counts."""
    with connect(get_settings().catalog_dsn) as conn:
        for row in CatalogRepository(conn).processing_report(dataset):
            typer.echo("\t".join(str(value) for value in row))

@app.command()
def find(dataset: str | None = None, modality: str | None = None, role: str | None = None, record: str | None = None, limit: int = 100, resolve: bool = False):
    settings = get_settings()
    with connect(settings.catalog_dsn) as conn:
        rows = CatalogRepository(conn).find(dataset, modality, role, record, limit)
    for row in rows:
        # v_raw_files.storage_uri is the 11th selected column.
        uri = row[10] if len(row) > 10 else row[0]
        typer.echo(f"{uri}\t{make_storage(settings).path(uri) if resolve else ''}".rstrip())

@app.command("run")
def run(sources: list[str], limit: int | None = None, workers: int | None = None):
    settings = get_settings(); selected = names() if "all" in sources else sources
    failed = False
    with httpx.Client(follow_redirects=True, timeout=settings.http_timeout_s, headers={"User-Agent": "thesis-ingest/0.1"}) as client:
        for name in selected:
            try:
                source = make(name); typer.echo(f"running {name}")
                with connect(settings.catalog_dsn) as conn:
                    from thesis_ingest.core.pipeline import run_ingest
                    summary = run_ingest(source, IngestContext(settings, client, make_storage(settings)), CatalogRepository(conn), limit, workers)
                    typer.echo(f"{name}: {summary.status}, {summary.ingested}/{summary.expected} files, {summary.failed} failed records")
                    failed = failed or summary.status != "succeeded"
            except Exception as exc:  # noqa: BLE001 - run all must continue to the next source
                failed = True; typer.echo(f"{name}: failed: {exc}", err=True)
    if failed: raise typer.Exit(1)

def main():
    logging.basicConfig(level=logging.INFO)
    logging.getLogger("httpx").setLevel(logging.WARNING)
    app()
