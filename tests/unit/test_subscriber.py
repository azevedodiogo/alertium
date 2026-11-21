from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import Mock

from src.common.config import SubscriberConfig, Subscription
from src.common.logger import Logger
from src.common.runtime import Runtime
from src.nodes.subscriber import Subscriber
from src.protocols.eventcast.messages import EventMessage, EventKind


OTHER_TEMPERATURE = "north/station8/temperature"
TEMPERATURE = "north/station7/temperature"


# Testa isoladamente o registo e a eliminação de duplicados no subscritor.
class DeliveryTests(unittest.TestCase):
    # Prepara o subscritor, os filtros iniciais e um registo temporário.
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="tp2-g2-")
        self.path = Path(self.temporary.name) / "sub.log"
        config = SubscriberConfig(("127.0.0.1", 7310), self.path, 30, (Subscription("north/*", 2),), ())
        self.subscriber = Subscriber("sub1", config, Runtime(threading.Event()))
        self.subscriber._filters = {"north/*": 2}
        self.logger = Logger(self.path, "sub1")

    # Fecha o registo e remove a pasta temporária do teste.
    def tearDown(self):
        self.logger.close()
        self.temporary.cleanup()

    # Verifica que receções G2 concorrentes produzem apenas uma linha.
    def test_concurrent_g2_repetitions_are_recorded_once(self):
        # Trata uma cópia da publicação G2 com outro ID de transmissão.
        def deliver(transmission_id):
            return self.subscriber._record_delivery(EventMessage(EventKind.DELIVER, transmission_id, 42, 2, TEMPERATURE, b"value=42"), self.logger)

        with ThreadPoolExecutor(max_workers=8) as workers:
            recorded = list(workers.map(deliver, range(1, 101)))
        self.assertEqual(sum(recorded), 1)
        self.assertEqual(len(self.path.read_text().splitlines()), 1)
        self.assertEqual(self.subscriber._delivered_publications, {(TEMPERATURE, 42)})

    # Verifica que o mesmo número de publicação em tópicos distintos gera duas linhas.
    def test_same_number_in_different_topics_is_recorded_twice(self):
        for topic in (TEMPERATURE, OTHER_TEMPERATURE):
            self.subscriber._record_delivery(EventMessage(EventKind.DELIVER, 1, 42, 2, topic), self.logger)
        self.assertEqual(len(self.path.read_text().splitlines()), 2)
        self.assertEqual(self.subscriber._delivered_publications, {(TEMPERATURE, 42), (OTHER_TEMPERATURE, 42)})

    # Verifica que G1 regista cada repetição aceite sem consultar o histórico.
    def test_g1_records_every_repetition_without_tracking_duplicates(self):
        for transmission_id in range(1, 51):
            self.assertTrue(self.subscriber._record_delivery(EventMessage(EventKind.DELIVER, transmission_id, 42, 1, TEMPERATURE), self.logger))
        self.assertEqual(len(self.path.read_text().splitlines()), 50)
        self.assertEqual(self.subscriber._delivered_publications, set())

    # Verifica que uma escrita falhada permite tentar registar de novo em G2.
    def test_failed_log_write_does_not_mark_the_publication_as_delivered(self):
        message = EventMessage(EventKind.DELIVER, 1, 42, 2, TEMPERATURE)
        failed_logger = Mock()
        failed_logger.write.side_effect = OSError("Simulated write failure")
        with self.assertRaises(OSError):
            self.subscriber._record_delivery(message, failed_logger)
        self.assertNotIn((TEMPERATURE, 42), self.subscriber._delivered_publications)
        self.assertTrue(self.subscriber._record_delivery(message, self.logger))
        self.assertEqual(len(self.path.read_text().splitlines()), 1)

    # Verifica que apenas as entregas G2 alimentam o histórico de duplicados.
    def test_g2_history_does_not_include_a_previous_g1_delivery(self):
        self.assertTrue(self.subscriber._record_delivery(EventMessage(EventKind.DELIVER, 1, 42, 1, TEMPERATURE), self.logger))
        self.assertEqual(self.subscriber._delivered_publications, set())
        self.assertTrue(self.subscriber._record_delivery(EventMessage(EventKind.DELIVER, 2, 42, 2, TEMPERATURE), self.logger))
        self.assertFalse(self.subscriber._record_delivery(EventMessage(EventKind.DELIVER, 3, 42, 2, TEMPERATURE), self.logger))
        self.assertEqual(len(self.path.read_text().splitlines()), 2)
        self.assertEqual(self.subscriber._delivered_publications, {(TEMPERATURE, 42)})
