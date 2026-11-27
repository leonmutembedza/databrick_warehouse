import logging
from concurrent.futures import ThreadPoolExecutor, as_completed
from itertools import islice

from thesis_ingest.core.download import download
from thesis_ingest.core.hashing import sha256
from thesis_ingest.core.models import FileResult, IngestedRecord, RunSummary
from thesis_ingest.core.progress import Progress
from thesis_ingest.sources.base import Source

log = logging.getLogger(__name__)


def run_ingest(source: Source, ctx, repo, limit=None, workers=None) -> RunSummary:
    run_id = repo.start_run(source.info)
    try:
        source.prepare(ctx)
        plans = list(islice(source.plan(ctx), limit)) if limit else list(source.plan(ctx))
    except Exception as exc:
        repo.record_failure(run_id, source.info.source_url, repr(exc)); repo.finish_run(run_id, "failed", str(exc)); raise
    expected = sum(len(p.files) for p in plans); repo.set_files_expected(run_id, expected)
    records = []; failures = 0
    progress = Progress(source.info.dataset_id, len(plans), expected)
    def one(plan):
        results = []
        for file_plan in plan.files:
            if file_plan.url:
                results.append(download(ctx.client, ctx.storage, source.info.dataset_id, file_plan))
            else:
                path = ctx.storage.path(ctx.storage.uri(source.info.dataset_id, file_plan.rel_path))
                if not path.exists():
                    raise FileNotFoundError(path)
                results.append(FileResult(file_plan, path, path.stat().st_size, sha256(path), None, True))
        paths = {r.plan.rel_path: r.path for r in results}; source.enrich(plan, paths)
        attrs = dict(plan.attrs); stats = attrs.pop("_stats", {})
        return IngestedRecord(plan, results, attrs.pop("sampling_rate_hz", None), attrs.pop("duration_s", None), attrs.pop("channels", []), attrs.pop("width_px", None), attrs.pop("height_px", None), {**attrs, **stats})
    try:
        with ThreadPoolExecutor(max_workers=workers or ctx.settings.download_workers) as pool:
            futures = {pool.submit(one, p): p for p in plans}
            for future in as_completed(futures):
                plan = futures[future]
                try: records.append(future.result())
                except Exception as exc:  # noqa: BLE001 - a record failure must not stop the batch
                    failures += 1; repo.record_failure(run_id, plan.source_record_id, f"{plan.source_record_id}: {exc!r}")
                    log.error("%s record %s failed: %r", source.info.dataset_id, plan.source_record_id, exc)
                    progress.update()
                else:
                    progress.update(len(records[-1].files))
                if len(records) and len(records) % ctx.settings.batch_size == 0:
                    repo.save_batch(run_id, source.info, records[-ctx.settings.batch_size:]); log.info("%s: processed %d/%d records", source.info.dataset_id, len(records), len(plans))
    except KeyboardInterrupt:
        repo.finish_run(run_id, "failed", "interrupted")
        raise
    if records and len(records) % ctx.settings.batch_size: repo.save_batch(run_id, source.info, records[-(len(records) % ctx.settings.batch_size):])
    progress.finish()
    status = "succeeded" if not failures else "partial" if records else "failed"
    repo.finish_run(run_id, status)
    return RunSummary(str(run_id), expected, sum(len(record.files) for record in records), failures, status)
