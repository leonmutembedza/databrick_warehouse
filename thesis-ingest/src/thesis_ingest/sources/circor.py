import csv
import re
import wave
from pathlib import Path

from thesis_ingest.core.models import DatasetInfo, RecordPlan
from thesis_ingest.sources.physionet import PhysioNetSource
from thesis_ingest.sources.util import read_wav_header


class CirCorSource(PhysioNetSource):
    slug = "circor-heart-sound"
    info = DatasetInfo("circor", "CirCor DigiScope", "audio", "https://physionet.org/content/circor-heart-sound/", None, "Open Data Commons Attribution v1.0")
    def __init__(self, version="1.0.3"): super().__init__(); self.version = version
    def prepare(self, ctx):
        super().prepare(ctx); self.patient_info = {}
        for _, rel in self.manifest:
            if Path(rel).name.lower() == "training_data.csv":
                path = ctx.storage.ensure(ctx.storage.uri(self.info.dataset_id, rel)); response = ctx.client.get(f"https://physionet.org/files/{self.slug}/{self.version}/{rel}"); response.raise_for_status(); path.write_bytes(response.content)
                with path.open(newline="", encoding="utf-8-sig", errors="replace") as f: rows = list(csv.DictReader(f))
                if rows:
                    key = next((k for k in rows[0] if "patient" in k.lower() and "id" in k.lower()), next(iter(rows[0])))
                    self.patient_info = {str(row.get(key, "")): row for row in rows}
                break
    def classify(self, rel_path):
        name = Path(rel_path).name
        if name.lower() in {"license.txt", "records", "sha256sums.txt", "training_data.csv"}: return None, "metadata"
        if name.lower().endswith(".wav"):
            match = re.match(r"^(\d+)(?:_(\d+))?_?(PV|TV|AV|MV|PhC)$", Path(name).stem, re.IGNORECASE)
            return (match.group(0), "audio") if match else (None, "metadata")
        if Path(name).suffix.lower() in {".txt", ".tsv", ".hea"}: return Path(name).stem, "annotation"
        return None, "metadata"
    def build_record(self, record_id, files):
        patient = re.match(r"\d+", record_id)
        return RecordPlan(record_id, patient.group(0) if patient else None, files, "wav", modality="audio")
    def enrich(self, plan, paths):
        audio = next((p for k, p in paths.items() if k.lower().endswith(".wav")), None)
        if audio:
            try: plan.attrs.update(read_wav_header(audio))
            except (OSError, wave.Error) as exc: plan.attrs["wav_error"] = str(exc)
        if plan.subject_id in getattr(self, "patient_info", {}): plan.attrs["subject_info"] = self.patient_info[plan.subject_id]
