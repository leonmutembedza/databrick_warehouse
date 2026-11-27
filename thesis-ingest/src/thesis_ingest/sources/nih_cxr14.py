import csv
import tarfile
from pathlib import Path

from thesis_ingest.core.download import download
from thesis_ingest.core.models import DatasetInfo, FilePlan, RecordPlan
from thesis_ingest.sources.base import IngestContext, Source
from thesis_ingest.sources.util import read_png_header

LABEL_URL = "https://nihcc.app.box.com/index.php?rm=box_download_shared_file&vanity_name=ChestXray-NIHCC&file_id=f_219760887468"
ARCHIVE_URL = "https://nihcc.box.com/shared/static/"
ARCHIVES = {
    1: ("vfk49d74nhbxq3nqjg0900w5nvkorp5c.gz", "fe8ed0a6961412fddcbb3603c11b3698"),
    2: ("i28rlmbvmfjbl8p2n3ril0pptcmcu9d1.gz", "ab07a2d7cbe6f65ddd97b4ed7bde10bf"),
    3: ("f1t00wrtdk94satdfb9olcolqx20z2jp.gz", "2301d03bde4c246388bad3876965d574"),
    4: ("0aowwzs5lhjrceb3qp67ahp0rd1l1etg.gz", "9f1b7f5aae01b13f4bc8e2c44a4b8ef6"),
    5: ("v5e3goj22zr6h8tzualxfsqlqaygfbsn.gz", "1861f3cd0ef7734df8104f2b0309023b"),
    6: ("asi7ikud9jwnkrnkj99jnpfkjdes7l6l.gz", "456b53a8b351afd92a35bc41444c58c8"),
    7: ("jn1b4mw4n6lnh74ovmcjb8y48h8xj07n.gz", "1075121ea20a137b87f290d6a4a5965e"),
    8: ("tvpxmn7qyrgl0w8wfh9kqfjskv6nmm1j.gz", "b61f34cec3aa69f295fbb593cbd9d443"),
    9: ("upyy3ml7qdumlgk2rfcvlb9k6gvqq2pj.gz", "442a3caa61ae9b64e61c561294d1e183"),
    10: ("l6nilvfa9cg3s28tqv1qc1olm3gnz54p.gz", "09ec81c4c31e32858ad8cf965c494b74"),
    11: ("hhq8fkdgvcari67vfhs7ppg2w6ni4jze.gz", "499aefc67207a5a97692424cf5dbeed5"),
    12: ("ioq wiy20ihqwyr8pf4c24eazhh281pbu.gz".replace(" ", ""), "dc9fda1757c2de0032b63347a7d2895c"),
}


class NIHCXR14Source(Source):
    info = DatasetInfo("nih_cxr14", "NIH ChestX-ray14", "image", "https://nihcc.app.box.com/v/ChestXray-NIHCC", "2017", "No restrictions; attribution to NIH Clinical Center required", citation="Wang et al., ChestX-ray8, CVPR 2017", notes="Box archives; no GCS")

    def prepare(self, ctx: IngestContext):
        root = ctx.storage.dataset_dir("nih_cxr14"); meta = root / "Data_Entry_2017_v2020.csv"; root.mkdir(parents=True, exist_ok=True)
        if not meta.exists():
            response = ctx.client.get(LABEL_URL); response.raise_for_status(); meta.write_bytes(response.content)
        if "Image Index" not in meta.open(encoding="utf-8-sig", errors="replace").readline():
            meta.unlink(missing_ok=True); raise RuntimeError("NIH labels are invalid; manually place Data_Entry_2017_v2020.csv in bronze/nih_cxr14")
        archives, images = root / "_archives", root / "images"; archives.mkdir(exist_ok=True); images.mkdir(exist_ok=True)
        for number in range(1, min(ctx.settings.nih_archives, 12) + 1):
            marker = archives / f"images_{number:02d}.extracted"
            if marker.exists(): continue
            name, expected = ARCHIVES[number]; archive = archives / f"images_{number:02d}.tar.gz"
            if not archive.exists():
                download(ctx.client, ctx.storage, "nih_cxr14", FilePlan(f"_archives/images_{number:02d}.tar.gz", ARCHIVE_URL + name, md5=expected, role="archive"))
            count = 0
            with tarfile.open(archive, "r:gz") as tar:
                for member in tar:
                    if member.isfile() and member.name.lower().endswith(".png"):
                        source = tar.extractfile(member); dest = images / Path(member.name).name
                        if source: dest.with_suffix(dest.suffix + ".part").write_bytes(source.read()); dest.with_suffix(dest.suffix + ".part").replace(dest); count += 1
            marker.write_text(str(count), encoding="utf-8")
            if not ctx.settings.nih_keep_archives: archive.unlink(missing_ok=True)
        self.root = root; self.labels = {r.get("Image Index", ""): r for r in csv.DictReader(meta.open(encoding="utf-8-sig", newline=""))}

    def plan(self, ctx):
        yield RecordPlan("_metadata", None, [FilePlan("Data_Entry_2017_v2020.csv", None, role="label")], "csv", modality="image")
        for image in sorted((self.root / "images").glob("*.png")):
            row = self.labels.get(image.name, {}); attrs = {"finding_labels": row.get("Finding Labels", "").split("|") if row else [], "no_label_row": not bool(row), "view_position": row.get("View Position")}
            yield RecordPlan(image.stem, row.get("Patient ID"), [FilePlan(f"images/{image.name}", None, role="image")], "png", attrs, "image")

    def enrich(self, plan, paths):
        image = next(iter(paths.values()), None)
        if image:
            header = read_png_header(image); plan.attrs.update({"width_px": header["width_px"], "height_px": header["height_px"], "png_bit_depth": header["bit_depth"], "png_color_type": header["color_type"]})
