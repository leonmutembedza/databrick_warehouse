import re
from pathlib import Path

from thesis_ingest.core.models import DatasetInfo, FilePlan, RecordPlan
from thesis_ingest.sources.physionet import PhysioNetSource
from thesis_ingest.sources.util import parse_wfdb_header


class BIDMCSource(PhysioNetSource):
    slug, version = "bidmc", "1.0.0"
    info = DatasetInfo("bidmc", "BIDMC PPG and Respiration", "ppg", "https://physionet.org/content/bidmc/1.0.0/", version, "Open Data Commons Attribution v1.0", notes="53 recordings")
    def classify(self, rel_path: str):
        name = Path(rel_path).name
        m = re.match(r"^bidmc_?(\d{2})", name)
        if not m: return None, "metadata"
        rid = f"bidmc{m.group(1)}"; lower = name.lower()
        role = "data"
        for token, candidate in ((".hea", "header"), ("n.dat", "numerics"), ("n.hea", "numerics_header"), (".breath", "annotation"), ("_breaths.csv", "annotation_csv"), ("_signals.csv", "waveform_csv"), ("_numerics.csv", "numerics_csv"), ("_fix.txt", "fixed_params"), (".dat", "waveform")):
            if lower.endswith(token): role = candidate; break
        return rid, role
    def build_record(self, record_id: str, files: list[FilePlan]) -> RecordPlan:
        return RecordPlan(record_id, record_id[-2:], files, "wfdb", modality="ppg")
    def enrich(self, plan, paths):
        header = next((p for k, p in paths.items() if k.endswith(".hea") and "n.hea" not in k), None)
        if header:
            plan.attrs.update(parse_wfdb_header(header))
