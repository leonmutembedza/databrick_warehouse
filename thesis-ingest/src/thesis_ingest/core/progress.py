import sys
from dataclasses import dataclass


@dataclass
class Progress:
    label: str
    total_records: int
    total_files: int
    stream: object = sys.stderr
    enabled: bool | None = None
    done_records: int = 0
    done_files: int = 0

    def __post_init__(self):
        if self.enabled is None:
            self.enabled = bool(getattr(self.stream, "isatty", lambda: False)())

    def update(self, files: int = 0) -> None:
        self.done_records += 1
        self.done_files += files
        if not self.enabled:
            return
        width = 28
        ratio = self.done_records / self.total_records if self.total_records else 1
        filled = min(width, int(width * ratio))
        bar = "=" * filled + ">" + " " * max(0, width - filled - 1)
        message = f"\r{self.label}: [{bar}] {self.done_records}/{self.total_records} records | {self.done_files}/{self.total_files} files"
        self.stream.write(message)
        self.stream.flush()

    def finish(self) -> None:
        if self.enabled:
            self.stream.write("\n")
            self.stream.flush()
