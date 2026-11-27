import csv
import re
from pathlib import Path

from thesis_ingest.core.models import DatasetInfo, RecordPlan
from thesis_ingest.sources.physionet import PhysioNetSource


class BUTPPGSource(PhysioNetSource):
    slug, version = "butppg", "2.0.0"
    info = DatasetInfo("butppg", "BUT PPG", "ppg", "https://physionet.org/content/butppg/2.0.0/", version, "PhysioNet open access")

    def prepare(self, ctx):
        super().prepare(ctx)
        self.quality = {}; self.subject_info = {}
        for checksum, rel in self.manifest:
            if Path(rel).name.lower() in {"quality-hr-ann.csv", "subject-info.csv"}:
                path = ctx.storage.ensure(ctx.storage.uri(self.info.dataset_id, rel))
                response = ctx.client.get(f"https://physionet.org/files/{self.slug}/{self.version}/{rel}"); response.raise_for_status(); path.write_bytes(response.content)
                with path.open(newline="", encoding="utf-8-sig", errors="replace") as f:
                    rows = list(csv.DictReader(f))
                target = self.quality if "quality" in rel.lower() else self.subject_info
                for row in rows:
                    key = next(iter(row.values()), "").split("_")[0]
                    if key: target[key] = {k.strip().lower().replace(" ", "_"): v for k, v in row.items()}

    def classify(self, rel_path):
        name = Path(rel_path).name
        match = re.match(r"^(\d{6})[_.]", name)
        if not match:
            return None, "metadata"
        lower = name.lower()
        role = next((r for suffix, r in (("_ppg.dat", "ppg_waveform"), ("_ppg.hea", "ppg_header"), ("_ecg.dat", "ecg_waveform"), ("_ecg.hea", "ecg_header"), ("_acc.dat", "acc_waveform"), ("_acc.hea", "acc_header"), (".qrs", "annotation")) if lower.endswith(suffix)), "data")
        return match.group(1), role

    def build_record(self, record_id, files):
        return RecordPlan(record_id, record_id[:3], files, "wfdb", modality="ppg")

    def enrich(self, plan, paths):
        key = plan.source_record_id
        if key in self.quality: plan.attrs.update({"quality_label": self.quality[key].get("quality_label"), "reference_hr_bpm": self.quality[key].get("reference_hr_bpm")})
        if plan.subject_id in self.subject_info: plan.attrs["subject_info"] = self.subject_info[plan.subject_id]
