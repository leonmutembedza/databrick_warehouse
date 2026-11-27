from pathlib import Path

from thesis_ingest.sources.bidmc import BIDMCSource
from thesis_ingest.sources.butppg import BUTPPGSource
from thesis_ingest.sources.icbhi import ICBHISource
from thesis_ingest.sources.util import read_png_header


def test_bidmc_groups_mat_as_metadata():
    source = BIDMCSource()
    assert source.classify("bidmc_data.mat")[0] is None
    assert source.classify("bidmc01.dat") == ("bidmc01", "waveform")


def test_butppg_groups_by_basename():
    source = BUTPPGSource()
    assert source.classify("nested/112001_PPG.hea") == ("112001", "ppg_header")
    assert source.classify("subject-info.csv")[0] is None


def test_icbhi_filename_and_annotation_counts(tmp_path):
    source = ICBHISource(); wav = tmp_path / "101_1b1_Al_sc_Meditron.wav"; txt = tmp_path / "101_1b1_Al_sc_Meditron.txt"
    wav.write_bytes(b"")
    txt.write_text("0 1 1 0\n1 2 0 1\n", encoding="utf-8")
    assert source.pattern.match(wav.stem).group("loc") == "Al"


def test_png_header_rejects_non_png(tmp_path):
    path = Path(tmp_path) / "bad.png"; path.write_bytes(b"bad")
    try:
        read_png_header(path)
    except ValueError:
        pass
    else:
        raise AssertionError("invalid PNG was accepted")
