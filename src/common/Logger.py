from pathlib import Path
import threading
import time


class Logger:
    def __init__(self, path: Path, identifier: str):
        self.identifier = identifier
        self.lock = threading.Lock()
        self.file = path.open("w", encoding="utf-8")

    def write(self, topic: str, message_id: int) -> None:
        with self.lock:
            timestamp_ms = time.time_ns() // 1_000_000
            self.file.write(f"{timestamp_ms} {self.identifier} {topic} {message_id}\n")
            self.file.flush()

    def close(self) -> None:
        with self.lock:
            self.file.close()
