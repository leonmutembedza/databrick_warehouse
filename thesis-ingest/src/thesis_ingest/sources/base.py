from abc import ABC, abstractmethod
from collections.abc import Iterator
from dataclasses import dataclass

import httpx

from thesis_ingest.config import Settings
from thesis_ingest.core.models import DatasetInfo, RecordPlan
from thesis_ingest.storage import LocalStorage


@dataclass
class IngestContext:
    settings: Settings
    client: httpx.Client
    storage: LocalStorage


class Source(ABC):
    info: DatasetInfo

    def prepare(self, ctx: IngestContext) -> None:
        return None

    @abstractmethod
    def plan(self, ctx: IngestContext) -> Iterator[RecordPlan]:
        yield RecordPlan("_metadata", None, [])

    def enrich(self, plan: RecordPlan, paths: dict[str, object]) -> None:
        return None
