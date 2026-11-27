from pathlib import Path

import numpy as np
import pytest
import wfdb

from thesis_ingest.processing.bidmc import make_gold_windows, process_record


def make_fixture(root: Path) -> None:
    target = root / "bidmc"
    target.mkdir()
    signal = np.column_stack((np.arange(40), np.arange(40) * 2)).astype(float)
    wfdb.wrsamp("bidmc01", fs=4, units=["mV", "mV"],
                sig_name=["PLETH", "RESP"], p_signal=signal, write_dir=str(target))


def test_bidmc_silver_and_gold_are_created(tmp_path):
    make_fixture(tmp_path)
    silver = tmp_path / "silver"
    gold = tmp_path / "gold"
    result = process_record(tmp_path, "bidmc01", silver, window_s=2)
    assert result["sampling_rate_hz"] == 4.0
    assert result["quality_flags"]["valid"] is True
    windows = make_gold_windows(silver, gold, "bidmc01", window_s=2)
    assert windows["n_windows"] == 5
    assert (gold / "bidmc" / "windows" / "bidmc01.csv").exists()


def test_bidmc_missing_header_fails_without_output(tmp_path):
    with pytest.raises(FileNotFoundError):
        process_record(tmp_path, "bidmc01", tmp_path / "silver")
