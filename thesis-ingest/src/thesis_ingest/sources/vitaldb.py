import csv
import gzip

from thesis_ingest.core.models import DatasetInfo, FilePlan, RecordPlan
from thesis_ingest.sources.base import Source


class VitalDBSource(Source):
    info = DatasetInfo("vitaldb", "VitalDB PPG tracks", "ppg", "https://api.vitaldb.net/", "1.0.0", "open access; see https://physionet.org/content/vitaldb/1.0.0/")
    def prepare(self, ctx):
        root = ctx.storage.dataset_dir("vitaldb") / "meta"; root.mkdir(parents=True, exist_ok=True)
        for name in ("cases.csv", "trks.csv"):
            dest = root / name
            if not dest.exists():
                response = ctx.client.get(f"https://api.vitaldb.net/{name[:-4]}"); response.raise_for_status(); dest.write_bytes(response.content)
        self.root = root
        self.cases = {r.get("caseid", ""): r for r in csv.DictReader((root / "cases.csv").open(newline="", encoding="utf-8"))}
    def plan(self, ctx):
        meta = [FilePlan("meta/cases.csv", None, role="label"), FilePlan("meta/trks.csv", None, role="label")]
        yield RecordPlan("_metadata", None, meta, "csv", modality="ppg")
        rows = list(csv.DictReader((self.root / "trks.csv").open(newline="", encoding="utf-8")))
        rows = sorted((r for r in rows if r.get("tname") == "SNUADC/PLETH"), key=lambda r: (int(r.get("caseid", 0)), r.get("tid", "")))[:ctx.settings.vitaldb_max_tracks]
        for row in rows:
            case, tid = row["caseid"], row["tid"]
            rel = f"tracks/{case}_{tid}.csv"
            yield RecordPlan(f"case{case}_{tid}", case, [FilePlan(rel, f"https://api.vitaldb.net/{tid}", role="waveform")], "csv", attrs={"subject_info": self.cases.get(case, {})}, modality="ppg")
    def enrich(self, plan, paths):
        path = next(iter(paths.values()), None)
        if not path: return
        opener = gzip.open if path.read_bytes()[:2] == b"\x1f\x8b" else open
        with opener(path, "rt", encoding="utf-8", errors="replace", newline="") as f:
            reader = csv.reader(f); header = next(reader); rows = list(reader)
        plan.native_format = "csv.gz" if path.read_bytes()[:2] == b"\x1f\x8b" else "csv"
        if rows and header:
            times = [float(r[0]) for r in rows if r and r[0]]
            if len(times) > 1 and times[-1] > times[0]: plan.attrs.update({"sampling_rate_hz": (len(times)-1)/(times[-1]-times[0]), "duration_s": times[-1]-times[0]})
            plan.attrs["channels"] = header[1:]
            plan.attrs["n_rows"] = len(rows)
            plan.attrs["n_missing"] = sum(1 for row in rows for value in row[1:] if not value.strip() or value.strip().lower() == "nan")
