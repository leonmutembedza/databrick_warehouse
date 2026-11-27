from io import StringIO

from thesis_ingest.core.progress import Progress


def test_progress_bar_updates_and_finishes():
    stream = StringIO(); progress = Progress("bidmc", 2, 4, stream=stream, enabled=True)
    progress.update(2); progress.update(2); progress.finish()
    output = stream.getvalue()
    assert "bidmc:" in output
    assert "2/2 records" in output
    assert output.endswith("\n")


def test_progress_is_silent_when_disabled():
    stream = StringIO(); progress = Progress("bidmc", 1, 1, stream=stream, enabled=False)
    progress.update(1); progress.finish()
    assert stream.getvalue() == ""
