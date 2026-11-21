# Três brokers comunicam por TCP e UDP através de loopback.

from collections import Counter
from pathlib import Path
import socket
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from src.common.config import BrokerConfig, SubscriberConfig, Subscription
from src.common.runtime import Runtime
from src.nodes.broker import Broker
from src.nodes.subscriber import Subscriber
from src.protocols.eventcast.messages import EventKind, decode_event
from src.protocols.eventcast.transport import EventCast
from src.protocols.subcontrol.messages import Operation, Reason, Role
from src.protocols.subcontrol.session import RequestRejected, connect
from tests.support.processes import free_port
from tests.support.waiting import wait_for


TOPIC = "north/station7/temperature"
UNREQUESTED = "south/station3/temperature"
REGION = "north/*"
STATION = "north/station7/*"


# Testa sessões, rotas e reencaminhamento numa linha de três brokers.
class PeerRoutingTests(unittest.TestCase):
    # Reserva endereços de loopback separados e uma pasta para os registos.
    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix="tp2-peers-")
        self.addCleanup(temp.cleanup)
        self.directory = Path(temp.name)
        self.controls = [(f"127.0.0.{index}", free_port(socket.SOCK_STREAM)) for index in (1, 2, 3)]
        self.datagrams = [(address, free_port(socket.SOCK_DGRAM)) for address, _ in self.controls]
        self.brokers: dict[int, Broker] = {}

    # Inicia uma aplicação e regista a sua paragem para a limpeza do teste.
    def start_application(self, application, runtime):
        worker = runtime.start_thread(f"test-{application.identifier}", lambda: application.run(time.monotonic()))

        # Para a aplicação, espera pela thread e propaga as suas falhas.
        def stop():
            runtime.stop.set()
            worker.join(timeout=4)
            self.assertFalse(worker.is_alive())
            runtime.join_threads()
            runtime.raise_failure()

        self.addCleanup(stop)

    # Inicia um broker com os vizinhos imediatos da linha.
    def start_broker(self, index):
        address, port = self.controls[index]
        peers = tuple(other for number, other in enumerate(self.controls) if abs(number - index) == 1)
        config = BrokerConfig(address, port, self.datagrams[index][1], 15, 5, peers)
        runtime = Runtime(threading.Event())
        broker = self.brokers[index] = Broker(f"broker{index + 1}", config, runtime)
        self.start_application(broker, runtime)
        return broker

    # Inicia os brokers fora de ordem e espera pelas ligações previstas.
    def start_line(self):
        for index in (2, 0, 1):
            self.start_broker(index)
        self.assertTrue(wait_for(lambda: all(self.neighbors(i) == expected for i, expected in enumerate((
            {"broker2"}, {"broker1", "broker3"}, {"broker2"},
        )))))

    # Procura a sessão ativa entre dois brokers do teste.
    def peer(self, index, neighbor):
        broker = self.brokers[index]
        with broker._lock:
            control = broker._sessions_by_id[f"broker{neighbor + 1}"]
            return broker._peering.link(control)

    # Lê os identificadores dos vizinhos ativos do broker.
    def neighbors(self, index):
        broker = self.brokers[index]
        with broker._lock:
            return {session.remote_id for session in broker._sessions if broker._peering.link(session) is not None}

    # Consulta os próximos saltos interessados num tópico.
    def routes(self, index, topic):
        broker = self.brokers[index]
        with broker._lock:
            return broker._peering._routes.next_hops(topic, None)

    # Inicia o subscritor e espera pela instalação dos filtros iniciais.
    def subscriber(self, index, identifier, filters):
        broker = self.brokers[index]
        config = SubscriberConfig(self.controls[index], self.directory / f"{identifier}.log", 15, filters, ())
        runtime = Runtime(threading.Event())
        self.start_application(Subscriber(identifier, config, runtime), runtime)
        self.assertTrue(wait_for(lambda: any(
            session.remote_id == identifier and len(installed) == len(filters)
            for session, installed in broker.subscription_snapshot().items()
        )))

    # Abre uma sessão de cliente e associa-lhe um transporte EventCast.
    def client(self, index, identifier, role, **options):
        events = EventCast()
        self.addCleanup(events.close)
        control = connect(identifier, role, events.port, self.controls[index], Runtime(threading.Event()), **options)
        self.addCleanup(control.close)
        events.start()
        return events, control

    # Lê o tópico e o ID da publicação de cada linha do registo.
    def rows(self, identifier):
        file = self.directory / f"{identifier}.log"
        return [line.split()[2:] for line in file.read_text().splitlines()] if file.exists() else []

    # Verifica que apenas os vizinhos configurados abrem uma sessão cada.
    def test_one_session_per_configured_neighbor_and_no_other_peers(self):
        self.start_line()
        with self.assertRaises(RequestRejected) as failure:
            self.client(1, "unexpected", Role.BROKER, source_ip="127.0.0.1",
                        listen_port=(1 if self.controls[0][1] != 1 else 2))
        self.assertEqual(failure.exception.reason, Reason.INVALID_ROLE)
        self.assertEqual(self.neighbors(1), {"broker1", "broker3"})

    # Verifica a sincronização de filtros instalados antes da ligação do vizinho.
    def test_peer_opening_syncs_interests_already_installed(self):
        self.start_broker(2)
        self.subscriber(2, "early", (Subscription(STATION, 2),))
        self.start_broker(0)
        self.start_broker(1)
        self.assertTrue(wait_for(lambda: self.routes(0, TOPIC) == {self.controls[1]}))

    # Verifica a abertura do caminho por um filtro tardio e a remoção pelo último cancelamento.
    def test_late_subscription_split_horizon_and_last_withdrawal(self):
        self.start_line()
        sender, control = self.client(0, "pub", Role.PUBLISHER)
        for topic in (TOPIC, UNREQUESTED):
            control.request(Operation.REGISTER, topic, qos=2)
        targets = {address: index for index, address in enumerate(self.datagrams)}
        forwards = []
        original_send = EventCast._send_datagram

        # Conta os FORWARD por salto durante as alterações de subscrição.
        def capture(events, data, target):
            message = decode_event(data)
            if message.kind == EventKind.FORWARD:
                forwards.append((events.port, targets[target], message.publication_id))
            original_send(events, data, target)

        with patch.object(EventCast, "_send_datagram", capture):
            sender.send(EventKind.PUBLISH, control.remote_udp, TOPIC, 1, 2, b"first")
            self.assertTrue(wait_for(lambda: sender.is_drained))
            self.assertEqual(forwards, [])
            self.subscriber(2, "sub", (Subscription(REGION, 2), Subscription(STATION, 1)))
            _, extra = self.client(2, "extra", Role.SUBSCRIBER)
            extra.request(Operation.SUBSCRIBE, REGION, qos=1)
            self.assertTrue(wait_for(lambda: self.routes(0, TOPIC) == {self.controls[1]}))
            self.assertEqual(self.routes(2, TOPIC), set())
            sender.send(EventKind.PUBLISH, control.remote_udp, TOPIC, 2, 2, b"second")
            sender.send(EventKind.PUBLISH, control.remote_udp, UNREQUESTED, 3, 2, b"third")
            self.assertTrue(wait_for(lambda: self.rows("sub") == [[TOPIC, "2"]] and sender.is_drained))
            self.assertEqual(forwards, [(self.datagrams[0][1], 1, 2), (self.datagrams[1][1], 2, 2)])
            extra.request(Operation.UNSUBSCRIBE, REGION)
            self.assertEqual(self.routes(0, TOPIC), {self.controls[1]})
            peer = self.brokers[2]
            with peer._lock:
                customer = peer._sessions_by_id["sub"]
            customer.close()
            self.assertTrue(wait_for(lambda: not self.routes(0, TOPIC)))
            sender.send(EventKind.PUBLISH, control.remote_udp, TOPIC, 4, 2, b"fourth")
            self.assertTrue(wait_for(lambda: sender.is_drained))
            self.assertEqual(len(forwards), 2)

    # Verifica a recuperação de perdas sem repetir trabalho aceite no salto seguinte.
    def test_lost_forward_and_ack_do_not_duplicate_downstream_work(self):
        self.start_line()
        self.subscriber(2, "g1", (Subscription(REGION, 1),))
        self.subscriber(2, "g2", (Subscription(REGION, 2),))
        self.assertTrue(wait_for(lambda: self.routes(0, TOPIC) == {self.controls[1]}))
        sender, control = self.client(0, "pub", Role.PUBLISHER)
        control.request(Operation.REGISTER, TOPIC, qos=2)
        last = self.brokers[2]
        with last._lock:
            g1 = last._sessions_by_id["g1"].remote_udp
            g2 = last._sessions_by_id["g2"].remote_udp
        # Descarta o primeiro ACK no primeiro salto entre brokers, os primeiros dados
        # no segundo salto e o primeiro ACK de cada subscritor.
        losses = {
            (EventKind.ACK, self.datagrams[1][1], self.datagrams[0]),
            (EventKind.FORWARD, self.datagrams[1][1], self.datagrams[2]),
            (EventKind.ACK, g1[1], self.datagrams[2]),
            (EventKind.ACK, g2[1], self.datagrams[2]),
        }
        datagrams = {}
        trace_lock = threading.Lock()
        original_send = EventCast._send_datagram

        # Regista o datagrama e descarta a primeira tentativa selecionada em cada caminho.
        def capture(events, data, target):
            key = decode_event(data).kind, events.port, target
            with trace_lock:
                datagrams.setdefault(key, []).append(data)
                if key in losses:
                    losses.remove(key)
                    return
            original_send(events, data, target)

        with patch.object(EventCast, "_send_datagram", capture):
            sender.send(EventKind.PUBLISH, control.remote_udp, TOPIC, 1, 2, b"sample")
            self.assertTrue(wait_for(lambda: len(self.rows("g1")) >= 2, 5))
            self.assertTrue(wait_for(lambda: all(b._events.is_drained for b in self.brokers.values()), 5))
        self.assertEqual(losses, set())
        self.assertEqual(self.rows("g1"), [[TOPIC, "1"], [TOPIC, "1"]])
        self.assertEqual(self.rows("g2"), [[TOPIC, "1"]])
        for index in (0, 1):
            frames = datagrams[EventKind.FORWARD, self.datagrams[index][1], self.datagrams[index + 1]]
            self.assertEqual(len(frames), 2)
            self.assertEqual(frames[0], frames[1])
        self.assertEqual(sum(key[0] == EventKind.FORWARD for key in datagrams), 2)

    # Verifica a transição de texto para IDs confirmados nos dois saltos.
    def test_repeated_topic_switches_to_confirmed_ids_on_each_link(self):
        self.start_line()
        self.subscriber(2, "sub", (Subscription(REGION, 2),))
        self.assertTrue(wait_for(lambda: self.routes(0, TOPIC) == {self.controls[1]}))
        sender, control = self.client(0, "pub", Role.PUBLISHER)
        control.request(Operation.REGISTER, TOPIC, qos=2)
        frames = {}
        original_send = EventCast._send_datagram

        # Guarda o datagrama por broker emissor e ID de publicação.
        def capture(events, data, target):
            message = decode_event(data)
            if message.kind == EventKind.FORWARD:
                frames[events.port, message.publication_id] = data
            original_send(events, data, target)

        with patch.object(EventCast, "_send_datagram", capture):
            for identifier in range(1, 5):
                sender.send(EventKind.PUBLISH, control.remote_udp, TOPIC, identifier, 2, b"value")

            # Lê a associação de IDs confirmada para o próximo salto.
            def confirmed(index):
                with self.brokers[index]._lock:
                    return self.peer(index, index + 1).outbound.ids_for(TOPIC)

            self.assertTrue(wait_for(lambda: confirmed(0) and confirmed(1)))
            sender.send(EventKind.PUBLISH, control.remote_udp, TOPIC, 5, 2, b"value")
            self.assertTrue(wait_for(lambda: len(self.rows("sub")) == 5))
        self.assertEqual(Counter(tuple(row) for row in self.rows("sub")),
                         Counter((TOPIC, str(identifier)) for identifier in range(1, 6)))
        for _, port in self.datagrams[:2]:
            self.assertEqual(decode_event(frames[port, 1]).topic, TOPIC)
            self.assertTrue(decode_event(frames[port, 5]).topic_ids)
            self.assertEqual(len(frames[port, 1]) - len(frames[port, 5]), 22)

    # Verifica a retirada de rotas de um vizinho parado e a entrega pelo caminho ativo.
    def test_stalled_neighbor_withdraws_its_routes_and_leaves_other_destinations_live(self):
        self.start_line()
        self.subscriber(2, "remote", (Subscription(UNREQUESTED, 2),))
        self.subscriber(1, "near", (Subscription(TOPIC, 2),))
        self.assertTrue(wait_for(lambda: self.routes(0, TOPIC) and self.routes(0, UNREQUESTED)))
        sender, control = self.client(0, "pub", Role.PUBLISHER)
        for topic in (TOPIC, UNREQUESTED):
            control.request(Operation.REGISTER, topic, qos=2)
        original_send = EventCast._send_datagram

        # Descarta os ACKs enviados pelo vizinho em teste.
        def drop_ack(events, data, target):
            if events.port == self.datagrams[2][1] and target == self.datagrams[1] and decode_event(data).kind == EventKind.ACK:
                return
            original_send(events, data, target)

        with patch.object(EventCast, "_send_datagram", drop_ack), patch("src.nodes.peering.PEER_ACK_TIMEOUT", 0.35):
            sender.send(EventKind.PUBLISH, control.remote_udp, UNREQUESTED, 1, 2, b"value")
            sender.send(EventKind.PUBLISH, control.remote_udp, TOPIC, 2, 2, b"value")
            self.assertTrue(wait_for(lambda: self.rows("near") == [[TOPIC, "2"]]))
            self.assertTrue(wait_for(lambda: not self.routes(0, UNREQUESTED)))
            sender.send(EventKind.PUBLISH, control.remote_udp, TOPIC, 3, 2, b"value")
            self.assertTrue(wait_for(lambda: len(self.rows("near")) == 2))
        self.assertEqual(self.neighbors(1), {"broker1"})
        self.assertEqual(self.rows("remote"), [[UNREQUESTED, "1"]])
