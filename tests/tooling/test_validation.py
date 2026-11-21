from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from src.common.config import PublishFlow, PublisherConfig, SubscriberConfig, Subscription, TimedAction
from src.protocols.subcontrol.messages import Operation
from tools.validation import read_log, validate_logs


ROOT = Path(__file__).resolve().parents[2]
TOPIC = "north/station7/temperature"


# Valida registos sintéticos e recolhidos segundo as regras de entrega.
class LogValidationTests(unittest.TestCase):
    # Cria uma pasta temporária para os dados de teste.
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="tp2-validation-")
        self.directory = Path(self.temporary.name)

    # Remove os registos e configurações temporários.
    def tearDown(self):
        self.temporary.cleanup()

    # Escreve as linhas fornecidas no registo de um participante.
    def log(self, identifier, publications):
        path = self.directory / f"{identifier}.log"
        path.write_text("".join(f"1700000000000 {identifier} {topic} {publication_id}\n" for topic, publication_id in publications), encoding="utf-8")
        return path

    # Cria uma configuração de publicador que aponta para o registo de teste.
    def publisher(self, identifier="pub1", topic=TOPIC, qos=2, publications=None):
        rows = [(topic, "1")] if publications is None else publications
        return PublisherConfig(("127.0.0.1", 7310), self.log(identifier, rows), 0, 1, (PublishFlow(topic, qos, 1, 1),))

    # Cria a configuração do subscritor com os filtros e registo pedidos.
    def subscriber(self, publications, filters=None, actions=()):
        filters = (Subscription("north/*", 2),) if filters is None else filters
        return SubscriberConfig(("127.0.0.1", 7310), self.log("sub1", publications), 10, filters, actions)

    # Verifica que IDs iguais em tópicos distintos identificam publicações diferentes.
    def test_same_publication_number_from_two_publishers_is_not_a_duplicate(self):
        second_topic = "north/station8/temperature"
        publishers = {"pub1": self.publisher(), "pub2": self.publisher("pub2", second_topic)}
        subscriber = self.subscriber([(TOPIC, "1"), (second_topic, "1")])
        result = validate_logs(publishers, {"sub1": subscriber})
        self.assertTrue(result.passed)
        self.assertEqual(result.subscribers[0].expected, 2)
        self.assertEqual(result.subscribers[0].g2_repeats, 0)

    # Verifica a classificação das repetições pelo QoS efetivo.
    def test_repetitions_use_the_effective_qos(self):
        for publication_qos in (1, 2):
            for subscription_qos in (1, 2):
                with self.subTest(publication_qos=publication_qos, subscription_qos=subscription_qos):
                    publisher = self.publisher(qos=publication_qos)
                    subscriber = self.subscriber([(TOPIC, "1"), (TOPIC, "1")], (Subscription("north/*", subscription_qos),))
                    result = validate_logs({"pub1": publisher}, {"sub1": subscriber})
                    effective_qos = min(publication_qos, subscription_qos)
                    self.assertEqual(result.passed, effective_qos == 1)
                    self.assertEqual(result.subscribers[0].g1_repeats, int(effective_qos == 1))
                    self.assertEqual(result.subscribers[0].g2_repeats, int(effective_qos == 2))

    # Verifica que filtros sobrepostos aplicam o maior QoS uma única vez.
    def test_overlapping_filters_select_the_strongest_qos_once(self):
        publisher = self.publisher()
        filters = (Subscription("north/*", 1), Subscription("north/station7/*", 2))
        subscriber = self.subscriber([(TOPIC, "1")], filters)
        result = validate_logs({"pub1": publisher}, {"sub1": subscriber})
        self.assertTrue(result.passed)
        self.assertEqual(result.subscribers[0].expected, 1)
        subscriber = self.subscriber([(TOPIC, "1"), (TOPIC, "1")], filters)
        self.assertFalse(validate_logs({"pub1": publisher}, {"sub1": subscriber}).passed)

    # Verifica a contagem de entregas em falta e inesperadas.
    def test_missing_and_unrequested_deliveries_are_reported(self):
        publisher = self.publisher()
        subscriber = self.subscriber([("south/station1/humidity", "1")])
        result = validate_logs({"pub1": publisher}, {"sub1": subscriber})
        self.assertFalse(result.passed)
        self.assertEqual(result.subscribers[0].missing, 1)
        self.assertEqual(result.subscribers[0].unexpected, 1)

    # Verifica que linhas em falta no publicador invalidam o resultado.
    def test_incomplete_source_log_does_not_produce_a_false_pass(self):
        publisher = self.publisher(publications=[])
        subscriber = self.subscriber([])
        result = validate_logs({"pub1": publisher}, {"sub1": subscriber})
        self.assertFalse(result.passed)
        self.assertTrue(result.publisher_errors)

    # Verifica a rejeição de campos inválidos e IDs de participantes inesperados.
    def test_invalid_log_fields_and_participant_ids_are_rejected(self):
        path = self.directory / "invalid.log"
        for row in ("1 pub1 topic\n", f"1 wrong {TOPIC} 1\n", f"x pub1 {TOPIC} 1\n", f"1 pub1 {TOPIC} 0\n", "1 pub1 north/* 1\n"):
            with self.subTest(row=row):
                path.write_text(row, encoding="utf-8")
                with self.assertRaises(ValueError):
                    read_log(path, "pub1")

    # Verifica que subscrições temporizadas exigem evidência da captura.
    def test_timed_subscriptions_are_not_certified_from_static_logs(self):
        publisher = self.publisher()
        actions = (TimedAction(1, Operation.UNSUBSCRIBE, "north/*"),)
        subscriber = self.subscriber([(TOPIC, "1")], actions=actions)
        with self.assertRaisesRegex(ValueError, "static subscriptions only"):
            validate_logs({"pub1": publisher}, {"sub1": subscriber})

    # Executa o validador noutra pasta sobre registos recolhidos.
    def test_terminal_validation_from_another_directory_and_collected_logs(self):
        publisher = self.publisher()
        subscriber = self.subscriber([(TOPIC, "1")])
        pub_config = self.directory / "publisher.conf"
        sub_config = self.directory / "subscriber.conf"
        pub_config.write_text(f"broker_control=127.0.0.1:7310\nlog=/unavailable-container-path/pub.log\nstart_after=0\ndrain=1\npublish={TOPIC} qos=2 count=1 rate=1\n", encoding="utf-8")
        sub_config.write_text("broker_control=127.0.0.1:7310\nlog=/unavailable-container-path/sub.log\nduration=10\nsubscribe=north/* qos=2\n", encoding="utf-8")
        command = [sys.executable, "-B", str(ROOT / "tools/validate.py"), "--validate-publisher", "pub1", str(pub_config), str(publisher.log), "--validate-subscriber", "sub1", str(sub_config), str(subscriber.log)]
        result = subprocess.run(command, cwd="/tmp", capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("VALIDATION PASSED", result.stdout)
        subscriber = self.subscriber([(TOPIC, "1"), (TOPIC, "1")])
        result = subprocess.run(command, cwd="/tmp", capture_output=True, text=True)
        self.assertEqual(result.returncode, 1)
        self.assertIn("G2_repeats=1", result.stdout)
        subscriber.log.unlink()
        result = subprocess.run(command, cwd="/tmp", capture_output=True, text=True)
        self.assertEqual(result.returncode, 2)
        self.assertIn("VALIDATION ERROR", result.stdout)
