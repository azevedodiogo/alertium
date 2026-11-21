from collections import Counter
from pathlib import Path
import socket
import subprocess
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from src.common.config import BrokerConfig, PublishFlow, PublisherConfig, SubscriberConfig, Subscription, TimedAction
from src.common.runtime import Runtime
from src.nodes.broker import Broker
from src.nodes.publisher import Publisher
from src.nodes.subscriber import Subscriber
from src.protocols.eventcast.messages import EventKind, decode_event
from src.protocols.eventcast.reliability import INITIAL_CWND
from src.protocols.eventcast.transport import EventCast
from src.protocols.subcontrol.messages import Operation, Role
from src.protocols.subcontrol.session import SubControl
from tests.support.processes import ROOT, ProcessHarness, free_port
from tests.support.waiting import wait_for
from tools.validation import validate_logs


ALERT = "south/station3/ignition"
OTHER_TEMPERATURE = "north/station8/temperature"
HUMIDITY = "north/station7/humidity"
TEMPERATURE = "north/station7/temperature"


# Disponibiliza aplicações em threads e registos temporários para os testes.
class ApplicationHarness(unittest.TestCase):
    # Reserva portas isoladas e cria uma pasta para os registos.
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="tp2-phase3-")
        self.directory = Path(self.temporary.name)
        self.control_port = free_port(socket.SOCK_STREAM)
        self.data_port = free_port(socket.SOCK_DGRAM)
        self.applications = []
        self.publisher_configs = {}
        self.subscriber_configs = {}

    # Para as threads das aplicações e propaga as suas falhas.
    def tearDown(self):
        for _, runtime, _ in self.applications:
            runtime.stop.set()
        for _, runtime, thread in self.applications:
            thread.join(timeout=4)
            self.assertFalse(thread.is_alive())
            runtime.join_threads()
            runtime.raise_failure()
        self.temporary.cleanup()

    # Inicia a aplicação com as definições comuns do teste.
    def launch(self, application_class, identifier, config):
        runtime = Runtime(threading.Event())
        application = application_class(identifier, config, runtime)
        thread = runtime.start_thread(f"test-{identifier}", lambda: application.run(time.monotonic()))
        self.applications.append((application, runtime, thread))
        return application, runtime, thread

    # Inicia um broker local com um prazo de expulsão configurável.
    def broker(self, evict_after=5):
        return self.launch(Broker, "broker1", BrokerConfig("127.0.0.1", self.control_port, self.data_port, 30, evict_after, ()))[0]

    # Inicia um subscritor com os filtros iniciais e agendados pedidos.
    def subscriber(self, identifier, subscriptions):
        config = SubscriberConfig(("127.0.0.1", self.control_port), self.directory / f"{identifier}.log", 30, tuple(subscriptions), ())
        self.subscriber_configs[identifier] = config
        return self.launch(Subscriber, identifier, config)[0]

    # Inicia um publicador com os fluxos e prazos pedidos.
    def publisher(self, identifier, flows):
        config = PublisherConfig(("127.0.0.1", self.control_port), self.directory / f"{identifier}.log", 0.1, 6, tuple(flows))
        self.publisher_configs[identifier] = config
        return self.launch(Publisher, identifier, config)

    # Lê as linhas de registo de um participante.
    def rows(self, identifier):
        path = self.directory / f"{identifier}.log"
        return [line.split() for line in path.read_text().splitlines()] if path.exists() else []


# Testa as alterações dos filtros locais e o QoS pedido.
class SubscriptionRulesTests(ApplicationHarness):
    # Verifica que repetir o filtro conserva o maior QoS até ao cancelamento.
    def test_repeated_initial_and_timed_filters_keep_maximum_until_cancelled(self):
        broker = self.broker()
        topic_filter = "north/*"
        actions = (TimedAction(0, Operation.SUBSCRIBE, topic_filter, 1), TimedAction(0, Operation.UNSUBSCRIBE, topic_filter), TimedAction(0, Operation.SUBSCRIBE, topic_filter, 1), TimedAction(0, Operation.SUBSCRIBE, topic_filter, 2))
        config = SubscriberConfig(("127.0.0.1", self.control_port), self.directory / "sub1.log", 30, (Subscription(topic_filter, 2), Subscription(topic_filter, 1)), actions)
        runtime = Runtime(threading.Event())
        subscriber = Subscriber("sub1", config, runtime)
        original_request = SubControl.request
        snapshots = []
        completed = threading.Event()

        # Regista os filtros do subscritor e do broker após cada pedido.
        def request(control, operation, *args, **kwargs):
            response = original_request(control, operation, *args, **kwargs)
            if control.role == Role.SUBSCRIBER and operation in (Operation.SUBSCRIBE, Operation.UNSUBSCRIBE):
                with subscriber._lock, broker._lock:
                    session = broker._sessions_by_id["sub1"]
                    snapshots.append((subscriber._filters.get(topic_filter), broker.subscription_snapshot()[session].get(topic_filter)))
                if len(snapshots) == 5:
                    completed.set()
            return response

        with patch.object(SubControl, "request", request):
            thread = runtime.start_thread("test-sub1", lambda: subscriber.run(time.monotonic()))
            self.applications.append((subscriber, runtime, thread))
            self.assertTrue(completed.wait(3))
        self.assertEqual(snapshots, [(2, 2), (2, 2), (None, None), (1, 1), (2, 2)])


# Testa a distribuição seletiva e a garantia G2 sob perdas.
class FanoutTests(ApplicationHarness):
    # Verifica as entregas esperadas para três publicadores e seis subscritores.
    def test_three_publishers_and_six_subscribers_under_data_and_ack_losses(self):
        broker = self.broker()
        subscribers = {
            "sub1": self.subscriber("sub1", (Subscription("north/*", 2), Subscription("north/station7/*", 1))),
            "sub2": self.subscriber("sub2", (Subscription(TEMPERATURE, 1),)),
            "sub3": self.subscriber("sub3", (Subscription(TEMPERATURE, 2),)),
            "sub4": self.subscriber("sub4", (Subscription("south/*", 2),)),
            "sub5": self.subscriber("sub5", (Subscription("north/station8/*", 1),)),
            "sub6": self.subscriber("sub6", (Subscription("east/*", 2),)),
        }

        # Verifica se todos os filtros previstos estão instalados antes da publicação.
        def all_subscribed():
            with broker._lock:
                return len(broker.subscription_snapshot()) == 6 and all(broker.subscription_snapshot().values())

        self.assertTrue(wait_for(all_subscribed))
        subscriber_ports = {subscriber._control.udp_port: identifier for identifier, subscriber in subscribers.items()}
        trace = []
        dropped = set()
        lock = threading.Lock()
        original_send = EventCast._send_datagram
        original_acknowledge = EventCast.acknowledge
        accepted = Counter()

        # Inspeciona o registo do recetor antes de enviar o ACK da entrega.
        def acknowledge_after_processing(events, message, address):
            if events.port == self.data_port:
                accepted[message.topic, message.publication_id] += 1
            else:
                identifier = subscriber_ports[events.port]
                if message.qos == 2:
                    self.assertIn((message.topic, message.publication_id), subscribers[identifier]._delivered_publications)
                    self.assertIn((message.topic, str(message.publication_id)), {tuple(row[2:]) for row in self.rows(identifier)})
            original_acknowledge(events, message, address)

        # Descarta os primeiros dados ou ACKs selecionados e guarda os envios.
        def send_with_losses(events, data, target):
            message = decode_event(data)
            key = None
            with lock:
                if message.kind == EventKind.PUBLISH:
                    key = ("publish-data", events.port)
                elif message.kind == EventKind.DELIVER:
                    key = ("deliver-data", target[1])
                elif events.port == self.data_port:
                    key = ("publish-ack", target[1])
                else:
                    key = ("deliver-ack", events.port)
                lost = key not in dropped
                if lost:
                    dropped.add(key)
                trace.append((events.port, target, message, data, lost))
            if not lost:
                original_send(events, data, target)

        with patch.object(EventCast, "_send_datagram", send_with_losses), patch.object(EventCast, "acknowledge", acknowledge_after_processing):
            publishers = [
                self.publisher("pub1", (PublishFlow(TEMPERATURE, 2, 20, 200), PublishFlow(HUMIDITY, 1, 10, 100))),
                self.publisher("pub2", (PublishFlow(ALERT, 2, 15, 150),)),
                self.publisher("pub3", (PublishFlow(OTHER_TEMPERATURE, 2, 12, 120),)),
            ]
            for _, runtime, thread in publishers:
                thread.join(timeout=7)
                self.assertFalse(thread.is_alive())
                runtime.raise_failure()

            # Verifica se todas as entregas do broker foram confirmadas.
            def deliveries_drained():
                with broker._events._lock:
                    return broker._events.is_drained

            self.assertTrue(wait_for(deliveries_drained, 6))

        result = validate_logs(self.publisher_configs, self.subscriber_configs)
        self.assertTrue(result.passed, result)
        results = {subscriber.identifier: subscriber for subscriber in result.subscribers}
        self.assertEqual({identifier: value.expected for identifier, value in results.items()}, {"sub1": 42, "sub2": 20, "sub3": 20, "sub4": 15, "sub5": 12, "sub6": 0})
        self.assertEqual(len(self.rows("sub3")), 20)
        self.assertEqual(len(self.rows("sub4")), 15)
        self.assertEqual(self.rows("sub6"), [])

        expected_qos = {"sub1": {TEMPERATURE: 2, HUMIDITY: 1, OTHER_TEMPERATURE: 2}, "sub2": {TEMPERATURE: 1}, "sub3": {TEMPERATURE: 2}, "sub4": {ALERT: 2}, "sub5": {OTHER_TEMPERATURE: 1}, "sub6": {}}
        unique_deliveries = {}
        versions = {}
        for port, target, message, data, _ in trace:
            if message.kind == EventKind.DELIVER:
                identifier = subscriber_ports[target[1]]
                self.assertIn(message.topic, expected_qos[identifier])
                self.assertEqual(message.qos, expected_qos[identifier][message.topic])
                unique_deliveries[target, message.transmission_id] = (identifier, message.topic, message.publication_id)
            if message.kind != EventKind.ACK:
                versions.setdefault((port, target, message.transmission_id), set()).add(data)
        self.assertTrue(all(len(data) == 1 for data in versions.values()))
        # Um PUBLISH repetido é aceite de novo em G1. Cada aceitação gera uma
        # entrega por subscritor interessado, mesmo com vários filtros correspondentes.
        counted_deliveries = Counter(unique_deliveries.values())
        for identifier, topics in expected_qos.items():
            for (topic, publication_id), count in accepted.items():
                self.assertEqual(counted_deliveries[identifier, topic, publication_id], count if topic in topics else 0)

    # Verifica que um destino bloqueado não trava a entrega G2 a outro.
    def test_stalled_subscriber_does_not_delay_healthy_g2_subscriber(self):
        broker = self.broker(evict_after=1.5)
        healthy = self.subscriber("healthy", (Subscription("north/*", 2),))
        stalled = self.subscriber("stalled", (Subscription("north/*", 2),))

        # Verifica se os dois subscritores instalaram os filtros.
        def subscribed():
            with broker._lock:
                return len(broker.subscription_snapshot()) == 2 and all(broker.subscription_snapshot().values())

        self.assertTrue(wait_for(subscribed))
        stalled_address = ("127.0.0.1", stalled._control.udp_port)
        original_send = EventCast._send_datagram

        # Descarta os ACKs do subscritor bloqueado enquanto o outro progride.
        def drop_stalled_acks(events, data, target):
            if events.port == stalled_address[1] and decode_event(data).kind == EventKind.ACK:
                return
            original_send(events, data, target)

        with patch.object(EventCast, "_send_datagram", drop_stalled_acks):
            _, runtime, thread = self.publisher("pub1", (PublishFlow(TEMPERATURE, 2, 96, 400),))
            self.assertTrue(wait_for(lambda: len(self.rows("healthy")) == 96, 1.2))
            thread.join(timeout=1)
            runtime.raise_failure()
            self.assertFalse(thread.is_alive())
            with broker._events._lock:
                outbox = broker._events._send_windows[stalled_address]
                self.assertEqual(len(outbox.inflight), int(INITIAL_CWND))
                self.assertGreater(len(outbox.queued), 0)
            with broker._lock:
                self.assertIn("stalled", broker._sessions_by_id)

            # Verifica se a sessão do subscritor bloqueado foi removida.
            def expelled():
                with broker._lock:
                    return "stalled" not in broker._sessions_by_id

            self.assertTrue(wait_for(expelled, 2.5))
            self.assertEqual(len(self.rows("stalled")), int(INITIAL_CWND))
            _, runtime, thread = self.publisher("pub2", (PublishFlow(OTHER_TEMPERATURE, 2, 3, 30),))
            thread.join(timeout=2)
            runtime.raise_failure()
            self.assertFalse(thread.is_alive())
            self.assertTrue(wait_for(lambda: len(self.rows("healthy")) == 99))
        result = validate_logs(self.publisher_configs, {"healthy": self.subscriber_configs["healthy"]})
        self.assertTrue(result.passed, result)
        self.assertEqual(healthy._delivered_publications, {(row[2], int(row[3])) for row in self.rows("healthy")})


# Testa o validador externo com registos de participantes reais.
class TerminalTests(ProcessHarness):
    # Corre o validador após um ensaio com vários processos de subscritores.
    def test_separate_validator_checks_real_fanout_logs_after_shutdown(self):
        config = self.directory / "broker1.conf"
        config.write_text(f"bind=127.0.0.1\ncontrol_port={self.control_port}\ndata_port={self.data_port}\nduration=2.8\nevict_after=5\n", encoding="utf-8")
        # Inicia os clientes primeiro para testar as tentativas de ligação durante o arranque do broker.
        self.subscriber("sub1", "subscribe=north/* qos=2\nsubscribe=north/station7/* qos=1\n", duration=2)
        self.subscriber("sub2", f"subscribe={TEMPERATURE} qos=1\n", duration=2)
        self.subscriber("sub3", "subscribe=south/* qos=2\n", duration=2)
        self.publisher(flows=f"publish={TEMPERATURE} qos=2 count=40 rate=100\n", start_after=0.3)
        command = ["python3", "-B", str(ROOT / "tools/validate.py"), "--validate-publisher", "pub1", str(self.directory / "pub1.conf"), str(self.directory / "pub1.log")]
        for identifier in ("sub1", "sub2", "sub3"):
            command.extend(("--validate-subscriber", identifier, str(self.directory / f"{identifier}.conf"), str(self.directory / f"{identifier}.log")))
        broker = subprocess.Popen([str(ROOT / "run.sh"), "broker", "--id", "broker1", "--config", str(config)], cwd=self.directory, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        self.processes.append(("broker1", broker))
        for identifier, process in self.processes:
            output, errors = process.communicate(timeout=6)
            self.assertEqual(process.returncode, 0, f"{identifier}: {output} {errors}")
            self.assertEqual(errors, "")
            self.assertEqual(output, "")
        result = subprocess.run(command, cwd="/tmp", capture_output=True, text=True, timeout=5)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("VALIDATION PASSED", result.stdout)
        for name in ("sub1", "sub2", "sub3"):
            self.assertIn(f"PASS {name}:", result.stdout)
