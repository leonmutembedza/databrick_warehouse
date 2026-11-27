import re
from urllib.parse import quote

from thesis_ingest.core.models import FilePlan, RecordPlan
from thesis_ingest.sources.base import IngestContext, Source


def parse_manifest(text: str) -> list[tuple[str, str]]:
    out = []
    for line in text.splitlines():
        parts = line.split()
        if len(parts) >= 2 and re.fullmatch(r"[0-9a-fA-F]{64}", parts[0]):
            out.append((parts[0].lower(), parts[-1].removeprefix("./")))
    return out


class PhysioNetSource(Source):
    slug = ""
    version = ""
    def __init__(self): self.manifest: list[tuple[str, str]] = []
    def prepare(self, ctx: IngestContext) -> None:
        base = f"https://physionet.org/files/{self.slug}/{self.version}/"
        response = ctx.client.get(base + "SHA256SUMS.txt")
        response.raise_for_status()
        self.manifest = parse_manifest(response.text)
        self.manifest.append(("", "SHA256SUMS.txt"))
    def classify(self, rel_path: str) -> tuple[str | None, str]:
        return None, "metadata"
    def build_record(self, record_id: str, files: list[FilePlan]) -> RecordPlan:
        return RecordPlan(record_id, None, files, "wfdb", modality=self.info.modality)
    def plan(self, ctx: IngestContext):
        grouped: dict[str | None, list[FilePlan]] = {}
        base = f"https://physionet.org/files/{self.slug}/{self.version}/"
        for checksum, rel in self.manifest:
            rid, role = self.classify(rel)
            grouped.setdefault(rid, []).append(FilePlan(rel, base + quote(rel, safe="/"), checksum or None, role=role))
        if None in grouped: yield RecordPlan("_metadata", None, grouped.pop(None), "metadata", modality=self.info.modality)
        for rid, files in sorted(grouped.items()): yield self.build_record(rid, files)
