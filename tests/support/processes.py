import os
from pathlib import Path
import socket
import subprocess
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[2]


# Pede ao sistema uma porta TCP ou UDP livre em loopback.
def free_port(kind: int) -> int:
    with socket.socket(socket.AF_INET, kind) as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


# Lança participantes de linha de comandos em pastas temporárias isoladas.
class ProcessHarness(unittest.TestCase):
    # Cria as pastas e reserva as portas de cada teste.
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="tp2-test-")
        self.directory = Path(self.temporary.name)
        self.control_port = free_port(socket.SOCK_STREAM)
        self.data_port = free_port(socket.SOCK_DGRAM)
        self.processes = []

    # Termina os processos restantes e remove os ficheiros temporários.
    def tearDown(self):
        for _, process in self.processes:
            if process.poll() is None:
                process.terminate()
        for _, process in self.processes:
            try:
                process.communicate(timeout=3)
            except subprocess.TimeoutExpired:
                process.kill()
                process.communicate()
        self.temporary.cleanup()

    # Escreve a configuração e executa o participante a partir da pasta temporária.
    def start(self, role, identifier, contents):
        config = self.directory / f"{identifier}.conf"
        config.write_text(contents, encoding="utf-8")
        process = subprocess.Popen(
            [str(ROOT / "run.sh"), role, "--id", identifier, "--config", str(config)],
            cwd=self.directory, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )
        self.processes.append((identifier, process))
        self.assertEqual(os.getpgid(process.pid), os.getpgrp())
        return process

    # Lança o broker para o ensaio local com subprocessos.
    def broker(self, duration=2.5, evict_after=5):
        return self.start("broker", "broker1", (
            f"bind=127.0.0.1\ncontrol_port={self.control_port}\ndata_port={self.data_port}\n"
            f"duration={duration}\nevict_after={evict_after}\n"
        ))

    # Lança o publicador com os fluxos e o drain escolhidos.
    def publisher(self, identifier="pub1", flows=None, start_after=0.35, drain=2):
        if flows is None:
            flows = "publish=north/station7/temperature qos=1 count=8 rate=40\n"
        return self.start("publisher", identifier, (
            f"broker_control=127.0.0.1:{self.control_port}\n"
            f"log={self.directory}/{identifier}.log\nstart_after={start_after}\ndrain={drain}\n{flows}"
        ))

    # Lança o subscritor com os filtros e a duração escolhidos.
    def subscriber(self, identifier="sub1", filters="subscribe=north/* qos=1\n", duration=1.7):
        return self.start("subscriber", identifier, (
            f"broker_control=127.0.0.1:{self.control_port}\n"
            f"log={self.directory}/{identifier}.log\nduration={duration}\n{filters}"
        ))

    # Lê os campos de cada linha do registo.
    def rows(self, identifier):
        path = self.directory / f"{identifier}.log"
        return [line.split() for line in path.read_text().splitlines()]

    # Verifica que todos os participantes terminaram com sucesso e sem escrever no terminal.
    def finish(self):
        for identifier, process in self.processes:
            output, errors = process.communicate(timeout=8)
            self.assertEqual(process.returncode, 0, f"{identifier}: {errors}")
            self.assertEqual(output, "")
            self.assertEqual(errors, "")
