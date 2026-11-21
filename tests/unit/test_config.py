from pathlib import Path
import tempfile
import unittest

from src.common.config import read_config
from src.protocols.subcontrol.messages import Operation, Role


# Verifica a leitura da configuração no formato do enunciado.
class ConfigurationTests(unittest.TestCase):
    # Verifica que a leitura preserva as declarações repetidas e opções com nome.
    def test_configuration_preserves_repeated_entries_and_named_options(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "subscriber.conf"
            path.write_text(
                f"broker_control = 127.0.0.1:43210\nlog = {directory}/sub.log\n"
                "duration = 2\nsubscribe = north/* qos=1 # comment\n"
                "subscribe = north/station7/* qos=2\n"
                "at = 0.5 unsubscribe=north/*\nat = 1 subscribe=south/* qos=2\n",
                encoding="utf-8",
            )
            config = read_config(path, Role.SUBSCRIBER)
            self.assertEqual(config.broker_control, ("127.0.0.1", 43210))
            self.assertEqual(len(config.subscribe), 2)
            self.assertEqual(config.actions[0].operation, Operation.UNSUBSCRIBE)
            self.assertEqual(config.actions[1].qos, 2)
            path.write_text("duration=2\n", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "Missing configuration keys"):
                read_config(path, Role.SUBSCRIBER)
