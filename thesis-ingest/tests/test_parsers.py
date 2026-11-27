from thesis_ingest.sources.physionet import parse_manifest
from thesis_ingest.sources.util import jsonable


def test_manifest(): assert parse_manifest("a"*64+"  ./x.dat\n") == [("a"*64,"x.dat")]
def test_jsonable(): assert jsonable(float("nan")) is None
