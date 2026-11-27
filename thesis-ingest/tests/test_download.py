import hashlib

import httpx

from thesis_ingest.core.download import download
from thesis_ingest.core.models import FilePlan
from thesis_ingest.storage import LocalStorage


def test_download_existing_valid_is_skipped(tmp_path):
    storage = LocalStorage(tmp_path); target = storage.ensure(storage.uri("x", "a.bin")); target.write_bytes(b"ok")
    plan = FilePlan("a.bin", "https://example.invalid/a", sha256=hashlib.sha256(b"ok").hexdigest())
    client = httpx.Client(transport=httpx.MockTransport(lambda request: httpx.Response(500)))
    result = download(client, storage, "x", plan)
    assert result.skipped is True


def test_download_ignored_range_replaces_partial(tmp_path):
    storage = LocalStorage(tmp_path); target = storage.ensure(storage.uri("x", "a.bin")); partial = target.with_name("a.bin.part"); partial.write_bytes(b"old")
    body = b"complete"
    def handler(request):
        assert request.headers.get("range") == "bytes=3-"
        return httpx.Response(200, content=body)
    plan = FilePlan("a.bin", "https://example.invalid/a", sha256=hashlib.sha256(body).hexdigest())
    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        result = download(client, storage, "x", plan)
    assert result.path.read_bytes() == body


def test_download_retries_server_error(tmp_path):
    storage = LocalStorage(tmp_path); calls = 0; body = b"retry"
    def handler(request):
        nonlocal calls
        calls += 1
        return httpx.Response(503) if calls == 1 else httpx.Response(200, content=body)
    plan = FilePlan("a.bin", "https://example.invalid/a", sha256=hashlib.sha256(body).hexdigest())
    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        download(client, storage, "x", plan)
    assert calls == 2
