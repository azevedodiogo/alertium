"""Required publication/delivery logs, flushed atomically after each line."""

from pathlib import Path
import threading
import time


class Logger:
    """Serialize Unix-millisecond log entries from all threads of one participant."""

    def __init__(self, path: Path, identifier: str):
        self._identifier = identifier
        self._lock = threading.Lock()
        self._file = path.open("w", encoding="utf-8")

    def write(self, topic: str, publication_id: int) -> None:
        with self._lock:
            timestamp_ms = time.time_ns() // 1_000_000
            self._file.write(f"{timestamp_ms} {self._identifier} {topic} {publication_id}\n")
            self._file.flush()

    def close(self) -> None:
        with self._lock:
            self._file.close()
