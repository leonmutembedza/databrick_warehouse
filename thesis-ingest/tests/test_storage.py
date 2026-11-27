from pathlib import Path

import pytest

from thesis_ingest.storage import LocalStorage


def test_roundtrip(tmp_path):
    s=LocalStorage(tmp_path); u=s.uri("x", "a/b.dat"); assert s.path(u)==Path(tmp_path)/"x"/"a"/"b.dat"
@pytest.mark.parametrize("p", ["../x", "/x", "a\\b"])
def test_reject(p, tmp_path):
    with pytest.raises(ValueError): LocalStorage(tmp_path).uri("x",p)
