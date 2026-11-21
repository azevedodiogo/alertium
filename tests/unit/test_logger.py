from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import tempfile
import time
import unittest

from src.common.logger import Logger


# Verifica o formato dos registos no disco e as escritas concorrentes.
class LoggerTests(unittest.TestCase):
    # Verifica o tempo Unix em milissegundos e a escrita imediata de cada linha.
    def test_logger_uses_unix_milliseconds_and_flushes_each_line(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "pub.log"
            logger = Logger(path, "pub1")
            before = time.time_ns() // 1_000_000
            try:
                logger.write("north/station7/temperature", 7)
                fields = path.read_text().split()
                self.assertEqual(fields[1:], ["pub1", "north/station7/temperature", "7"])
                self.assertGreaterEqual(int(fields[0]), before)
                self.assertLessEqual(int(fields[0]), time.time_ns() // 1_000_000)
            finally:
                logger.close()

    # Verifica que escritas de threads concorrentes produzem linhas completas.
    def test_logger_serializes_lines_from_multiple_threads(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "pub.log"
            logger = Logger(path, "pub1")
            try:
                # Escreve as linhas de uma thread através do registo partilhado.
                def write(worker):
                    for index in range(50):
                        logger.write("north/station7/temperature", worker * 50 + index + 1)

                with ThreadPoolExecutor(max_workers=4) as workers:
                    list(workers.map(write, range(4)))
                rows = [line.split() for line in path.read_text().splitlines()]
                self.assertEqual(len(rows), 200)
                self.assertTrue(all(len(row) == 4 for row in rows))
                self.assertEqual({int(row[3]) for row in rows}, set(range(1, 201)))
            finally:
                logger.close()
