import csv
import re
import shutil
import zipfile
from pathlib import Path

from thesis_ingest.core.models import DatasetInfo, FilePlan, RecordPlan
from thesis_ingest.sources.base import IngestContext, Source
from thesis_ingest.sources.util import read_wav_header


class ICBHISource(Source):
    info = DatasetInfo("icbhi", "ICBHI 2017 respiratory sounds", "audio", "https://ai4eu.dei.uc.pt/respiratory-sounds-dataset/", "2017", "Freely available for research", "registered")
    pattern = re.compile(r"^(?P<pid>\d+)_(?P<idx>[^_]+)_(?P<loc>[A-Za-z]{2})_(?P<mode>sc|mc)_(?P<equip>[^_.]+)$", re.IGNORECASE)
    def prepare(self, ctx: IngestContext):
        source = ctx.settings.icbhi_source
        if not source or not source.exists(): raise FileNotFoundError("ICBHI_SOURCE must point to the downloaded ICBHI zip or extracted folder")
        target = ctx.storage.dataset_dir("icbhi"); target.mkdir(parents=True, exist_ok=True)
        if source.is_file():
            with zipfile.ZipFile(source) as archive:
                for member in archive.infolist():
                    if not member.is_dir() and Path(member.filename).suffix.lower() in {".wav", ".txt", ".csv"}:
                        dest = target / Path(member.filename).name
                        if not dest.exists() or dest.stat().st_size != member.file_size: dest.write_bytes(archive.read(member))
        else:
            for path in source.rglob("*"):
                if path.is_file() and path.suffix.lower() in {".wav", ".txt", ".csv"}:
                    dest = target / path.name
                    if not dest.exists() or dest.stat().st_size != path.stat().st_size: shutil.copyfile(path, dest)
        self.root = target; self.diagnosis = {}; self.demographics = {}
        for path in target.glob("*"):
            lower = path.name.lower()
            if "diagnos" in lower:
                for line in path.read_text(errors="replace").splitlines():
                    fields = [part.strip() for part in line.replace(",", " ").split()]
                    if len(fields) >= 2: self.diagnosis[fields[0]] = fields[1]
            elif "demographic" in lower:
                with path.open(newline="", errors="replace") as f:
                    for row in csv.reader(f):
                        if row and row[0].strip().isdigit(): self.demographics[row[0].strip()] = row[1:]
    def plan(self, ctx):
        files = sorted(self.root.glob("*")); metadata = [FilePlan(p.name, None, role="metadata") for p in files if "diagnos" in p.name.lower() or "demographic" in p.name.lower() or "train" in p.name.lower() or "test" in p.name.lower()]
        yield RecordPlan("_metadata", None, metadata, "csv", modality="audio")
        groups = {}
        for p in files:
            match = self.pattern.match(p.stem)
            if match: groups.setdefault(p.stem, []).append(FilePlan(p.name, None, role="audio" if p.suffix.lower()==".wav" else "annotation"))
        for rid, fps in sorted(groups.items()):
            m = self.pattern.match(rid); attrs = {"location": m.group("loc"), "mode": m.group("mode"), "equipment": m.group("equip")}
            if m.group("pid") in self.diagnosis: attrs["diagnosis"] = self.diagnosis[m.group("pid")]
            if m.group("pid") in self.demographics: attrs["demographics"] = self.demographics[m.group("pid")]
            yield RecordPlan(rid, m.group("pid"), fps, "wav", attrs, "audio")
    def enrich(self, plan, paths):
        wav = next((p for p in paths.values() if p.suffix.lower()==".wav"), None)
        if wav:
            try: plan.attrs.update(read_wav_header(wav))
            except (OSError, ValueError) as exc: plan.attrs["wav_error"] = str(exc)
        annotation = next((p for p in paths.values() if p.suffix.lower() == ".txt"), None)
        if annotation:
            rows = [line.split() for line in annotation.read_text(errors="replace").splitlines() if line.strip()]
            valid = [row for row in rows if len(row) >= 4]
            plan.attrs.update({"n_cycles": len(valid), "n_crackle_cycles": sum(row[2] == "1" for row in valid), "n_wheeze_cycles": sum(row[3] == "1" for row in valid)})
