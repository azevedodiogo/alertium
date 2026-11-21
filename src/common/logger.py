# Registos de publicações e entregas, descarregados a cada linha.

from pathlib import Path
import threading
import time


# Escreve os registos de um participante de forma sincronizada.
class Logger:
    # Abre o registo em UTF-8 e cria um bloqueio para as escritas.
    def __init__(self, path: Path, identifier: str):
        self._identifier = identifier
        self._lock = threading.Lock()
        self._file = path.open("w", encoding="utf-8")

    # Escreve e descarrega de imediato uma linha com tempo Unix em milissegundos.
    def write(self, topic: str, publication_id: int) -> None:
        with self._lock:
            timestamp_ms = time.time_ns() // 1_000_000
            self._file.write(f"{timestamp_ms} {self._identifier} {topic} {publication_id}\n")
            self._file.flush()

    # Fecha o registo com o mesmo bloqueio usado na escrita.
    def close(self) -> None:
        with self._lock:
            self._file.close()
