import logging
import os
from pathlib import Path

import httpx
from tenacity import (
    retry,
    retry_if_exception,
    stop_after_attempt,
    wait_exponential,
)

from thesis_ingest.core.hashing import md5, sha256
from thesis_ingest.core.models import FilePlan, FileResult
from thesis_ingest.storage import LocalStorage

log = logging.getLogger(__name__)


class DownloadError(RuntimeError):
    pass


def _valid(path: Path, plan: FilePlan) -> bool:
    return path.exists() and (plan.size is None or path.stat().st_size == plan.size) and (plan.sha256 is None or sha256(path) == plan.sha256) and (plan.md5 is None or md5(path) == plan.md5)


def download(client: httpx.Client, storage: LocalStorage, dataset_id: str, plan: FilePlan) -> FileResult:
    dest = storage.ensure(storage.uri(dataset_id, plan.rel_path))
    if _valid(dest, plan):
        return FileResult(plan, dest, dest.stat().st_size, sha256(dest), plan.sha256 is not None or plan.md5 is not None, True)
    if dest.exists():
        dest.unlink()

    def retryable(exc: BaseException) -> bool:
        if isinstance(exc, httpx.HTTPStatusError):
            return exc.response.status_code == 429 or exc.response.status_code >= 500
        return isinstance(exc, (httpx.TransportError, DownloadError))

    @retry(stop=stop_after_attempt(3), wait=wait_exponential(multiplier=0.2, max=3), retry=retry_if_exception(retryable))
    def fetch() -> None:
        part = Path(str(dest) + ".part")
        offset = part.stat().st_size if part.exists() else 0
        headers = {"Accept-Encoding": "identity"}
        if offset:
            headers["Range"] = f"bytes={offset}-"
        with client.stream("GET", plan.url or "", headers=headers) as response:
            if response.status_code == 416:
                part.unlink(missing_ok=True)
                raise DownloadError("range rejected; restarting")
            response.raise_for_status()
            mode = "ab" if offset and response.status_code == 206 else "wb"
            with part.open(mode) as f:
                for block in response.iter_bytes():
                    f.write(block)
        if not _valid(part, plan):
            raise DownloadError(f"download verification failed for {plan.rel_path}")
        os.replace(part, dest)

    fetch()
    return FileResult(plan, dest, dest.stat().st_size, sha256(dest), plan.sha256 is not None or plan.md5 is not None)
