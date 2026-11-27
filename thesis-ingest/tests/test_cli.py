from pathlib import Path

from thesis_ingest.storage import LocalStorage


def test_v_raw_files_storage_uri_column_is_resolvable(tmp_path):
    row = ("bidmc", "ppg", "open", "bidmc01", "01", "wfdb", 125.0, 10.0, {}, "waveform", "bronze://bidmc/bidmc01.dat", 12, "a" * 64)
    uri = row[10]
    assert LocalStorage(Path(tmp_path)).path(uri).name == "bidmc01.dat"
