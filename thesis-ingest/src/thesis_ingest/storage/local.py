from pathlib import Path, PurePosixPath
from urllib.parse import urlsplit

from thesis_ingest.config import Settings


class LocalStorage:
    def __init__(self, root: Path):
        self.root = root

    @staticmethod
    def _rel(rel: str) -> PurePosixPath:
        if not rel or "\\" in rel:
            raise ValueError("storage paths must be non-empty POSIX paths")
        p = PurePosixPath(rel)
        if p.is_absolute() or ".." in p.parts:
            raise ValueError("storage path traversal or absolute path rejected")
        return p

    def dataset_dir(self, dataset_id: str) -> Path:
        self._rel(dataset_id)
        return self.root / dataset_id

    def uri(self, dataset_id: str, rel: str) -> str:
        return f"bronze://{dataset_id}/{self._rel(rel).as_posix()}"

    def path(self, uri: str) -> Path:
        parsed = urlsplit(uri)
        if parsed.scheme != "bronze" or not parsed.netloc:
            raise ValueError("expected bronze://<dataset>/<relative-path>")
        rel = self._rel(parsed.path.lstrip("/"))
        return self.dataset_dir(parsed.netloc) / Path(*rel.parts)

    def ensure(self, uri: str) -> Path:
        path = self.path(uri)
        path.parent.mkdir(parents=True, exist_ok=True)
        return path


def make_storage(settings: Settings) -> LocalStorage:
    if settings.bronze_backend != "local":
        raise ValueError(f"unsupported bronze backend: {settings.bronze_backend}")
    return LocalStorage(settings.bronze_root)
