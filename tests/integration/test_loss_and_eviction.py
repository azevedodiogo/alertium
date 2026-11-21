from pathlib import Path
import signal
import socket
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from src.common.config import BrokerConfig, PublishFlow, PublisherConfig, SubscriberConfig, Subscription
from src.common.runtime import Runtime
from src.nodes.broker import Broker
from src.nodes.publisher import Publisher
from src.nodes.subscriber import Subscriber
from src.protocols.eventcast.messages import EventKind, decode_event
from src.protocols.eventcast.transport import EventCast
from src.protocols.subcontrol.messages import Reason, Role
from src.protocols.subcontrol.session import RequestRejected, connect
from tests.support.processes import ProcessHarness, free_port
from tests.support.waiting import wait_for


TOPIC = "north/station7/temperature"


# Testa a recuperação de dados e ACKs nos dois saltos entre clientes e broker.
class LossIntegrationTests(unittest.TestCase):
    # Verifica a entrega completa em G1 com perdas deliberadas nos dois saltos.
    def test_data_and_ack_losses_on_both_hops_deliver_every_publication_in_g1(self):
        with tempfile.TemporaryDirectory(prefix="tp2-loss-") as directory:
            directory = Path(directory)
            control_port = free_port(socket.SOCK_STREAM)
            data_port = free_port(socket.SOCK_DGRAM)
            address = ("127.0.0.1", control_port)
            applications = []
            trace = []
            dropped = set()
            fault_lock = threading.Lock()
            original_send = EventCast._send_datagram

            # Descarta e regista a primeira transmissão selecionada para cada perda.
            def send_with_losses(events, data, target):
                message = decode_event(data)
                key = None
                with fault_lock:
                    if message.kind == EventKind.PUBLISH and message.publication_id == 2:
                        key = "publish-data"
                    elif message.kind == EventKind.DELIVER and message.publication_id == 3:
                        key = "deliver-data"
                    elif message.kind == EventKind.ACK and events.port == data_port:
                        key = "publish-ack"
                    elif message.kind == EventKind.ACK and events.port != data_port:
                        key = "deliver-ack"
                    lost = key is not None and key not in dropped
                    if lost:
                        dropped.add(key)
                    trace.append((events.port, message, data, lost))
                if not lost:
                    original_send(events, data, target)

            # Inicia a aplicação numa thread e regista-a para a limpeza.
            def launch(application_class, identifier, config):
                runtime = Runtime(threading.Event())
                application = application_class(identifier, config, runtime)
                thread = runtime.start_thread(f"test-{identifier}", lambda: application.run(time.monotonic()))
                applications.append((application, runtime, thread))
                return application, runtime, thread

            with patch.object(EventCast, "_send_datagram", send_with_losses):
                try:
                    broker, _, _ = launch(Broker, "broker1", BrokerConfig("127.0.0.1", control_port, data_port, 30, 5, ()))
                    subscriber, _, _ = launch(Subscriber, "sub1", SubscriberConfig(address, directory / "sub.log", 30, (Subscription("north/*", 1),), ()))
                    self.assertTrue(wait_for(lambda: subscriber._control is not None and bool(subscriber._filters)))
                    _, publisher_runtime, publisher_thread = launch(Publisher, "pub1", PublisherConfig(address, directory / "pub.log", 0.1, 6, (PublishFlow(TOPIC, 1, 12, 100),)))
                    publisher_thread.join(timeout=7)
                    self.assertFalse(publisher_thread.is_alive())
                    publisher_runtime.raise_failure()

                    # Verifica se o broker recebeu confirmações de todas as entregas em fila.
                    def all_deliveries_confirmed():
                        with broker._events._lock:
                            return broker._events.is_drained

                    self.assertTrue(wait_for(all_deliveries_confirmed, 5))
                    published = [line.split() for line in (directory / "pub.log").read_text().splitlines()]
                    delivered = [line.split() for line in (directory / "sub.log").read_text().splitlines()]
                    self.assertEqual(len(published), 12)
                    self.assertEqual({tuple(row[2:]) for row in published}, {tuple(row[2:]) for row in delivered})
                    self.assertEqual(dropped, {"publish-data", "deliver-data", "publish-ack", "deliver-ack"})
                    # As retransmissões reutilizam os mesmos bytes e IDs em cada salto.
                    transmissions = {}
                    for port, message, data, _ in trace:
                        if message.kind != EventKind.ACK:
                            transmissions.setdefault((port, message.transmission_id), set()).add(data)
                    self.assertTrue(all(len(versions) == 1 for versions in transmissions.values()))
                finally:
                    for _, runtime, _ in applications:
                        runtime.stop.set()
                    for _, runtime, thread in applications:
                        thread.join(timeout=4)
                        self.assertFalse(thread.is_alive())
                        runtime.join_threads()
                        runtime.raise_failure()


# Testa a expulsão de subscritores parados e o tratamento de subscritores inativos.
class PauseTests(ProcessHarness):
    # Verifica que uma pausa curta mantém a sessão e todas as entregas esperadas.
    def test_sigstop_shorter_than_evict_after_keeps_the_session_and_delivers_all(self):
        self.broker(duration=3.5, evict_after=1.2)
        subscriber = self.subscriber(duration=3)
        self.publisher(flows=f"publish={TOPIC} qos=1 count=40 rate=25\n", start_after=0.2)
        path = self.directory / "sub1.log"
        self.assertTrue(wait_for(lambda: path.exists() and len(path.read_text().splitlines()) >= 3))
        subscriber.send_signal(signal.SIGSTOP)
        try:
            time.sleep(0.25)
        finally:
            subscriber.send_signal(signal.SIGCONT)
        self.finish()
        self.assertEqual({tuple(row[2:]) for row in self.rows("pub1")}, {tuple(row[2:]) for row in self.rows("sub1")})
        self.assertEqual(len(self.rows("pub1")), 40)

    # Verifica que uma pausa longa fecha o TCP e interrompe as entregas.
    def test_sigstop_longer_than_evict_after_closes_tcp_and_stops_future_deliveries(self):
        evict_after = 0.6
        self.broker(duration=3.5, evict_after=evict_after)
        subscriber = self.subscriber(duration=3)
        self.publisher(flows=f"publish={TOPIC} qos=1 count=60 rate=30\n", start_after=0.2)
        path = self.directory / "sub1.log"
        self.assertTrue(wait_for(lambda: path.exists() and len(path.read_text().splitlines()) >= 3))
        stopped_at = time.monotonic()
        subscriber.send_signal(signal.SIGSTOP)
        probe = EventCast()
        runtime = Runtime(threading.Event())
        replacement = None
        try:
            # Reutilizar o mesmo ID confirma que a sessão TCP original foi removida.
            while time.monotonic() - stopped_at < evict_after + 0.5:
                try:
                    replacement = connect("sub1", Role.SUBSCRIBER, probe.port, ("127.0.0.1", self.control_port), runtime)
                    break
                except RequestRejected as exc:
                    self.assertEqual(exc.reason, Reason.DUPLICATE_ID)
                    time.sleep(0.02)
            self.assertIsNotNone(replacement)
            self.assertGreaterEqual(time.monotonic() - stopped_at, evict_after - 0.1)
            self.assertLess(time.monotonic() - stopped_at, evict_after + 0.5)
            closed_ms = time.time_ns() // 1_000_000
            replacement.close()
            replacement = None
            time.sleep(0.2)
        finally:
            if replacement is not None:
                replacement.close()
            probe.close()
            runtime.join_threads()
            subscriber.send_signal(signal.SIGCONT)
        self.finish()
        after_close = {tuple(row[2:]) for row in self.rows("pub1") if int(row[0]) > closed_ms}
        self.assertTrue(after_close)
        self.assertTrue(after_close.isdisjoint({tuple(row[2:]) for row in self.rows("sub1")}))

    # Verifica que a sessão sem trabalho pendente continua ligada.
    def test_idle_subscriber_is_not_evicted_without_pending_deliveries(self):
        self.broker(duration=1.2, evict_after=0.1)
        subscriber = self.subscriber(duration=0.9)
        self.publisher(flows="")
        time.sleep(0.5)
        self.assertIsNone(subscriber.poll())
        self.finish()
        self.assertEqual(self.rows("sub1"), [])
