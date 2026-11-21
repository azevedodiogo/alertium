from collections import Counter
import socket
import time
import unittest
from unittest.mock import patch

from src.protocols.eventcast.messages import EventKind, EventMessage, decode_event, encode_event
from src.protocols.eventcast.reliability import ACK_DELAY, CLOCK_GRANULARITY, INITIAL_RTO, MAX_RTO, MIN_RTO, RtoEstimator, WINDOW_SIZE
from src.protocols.eventcast.transport import EventCast
from tests.support.eventcast import pending_transmissions, warm_window
from tests.support.waiting import wait_for


TOPIC = "north/station7/temperature"


# Verifica diretamente o cálculo do timeout adaptativo.
class RtoTests(unittest.TestCase):
    # Verifica que um RTT estável deixa margem para ACKs agrupados.
    def test_stable_rtt_keeps_margin_for_delayed_acks(self):
        estimator = RtoEstimator()
        for _ in range(40):
            estimator.observe(0.2)
        self.assertAlmostEqual(estimator.rto, 0.2 + ACK_DELAY + CLOCK_GRANULARITY)

    # Verifica a resposta do estimador à variação e os seus limites.
    def test_estimator_tracks_latency_and_variation_with_bounds(self):
        estimator = RtoEstimator()
        self.assertEqual(estimator.rto, INITIAL_RTO)
        estimator.observe(0.1)
        self.assertAlmostEqual(estimator.srtt, 0.1)
        self.assertAlmostEqual(estimator.rttvar, 0.05)
        self.assertAlmostEqual(estimator.rto, 0.3)
        estimator.observe(0.3)
        self.assertAlmostEqual(estimator.srtt, 0.125)
        self.assertAlmostEqual(estimator.rttvar, 0.0875)
        self.assertAlmostEqual(estimator.rto, 0.475)
        for _ in range(100):
            estimator.observe(0.001)
        self.assertEqual(estimator.rto, MIN_RTO)
        estimator.observe(20)
        self.assertEqual(estimator.rto, MAX_RTO)


# Testa a fiabilidade e as filas por destino com sockets UDP.
class TransportTests(unittest.TestCase):
    # Inicializa as listas de transportes e recetores.
    def setUp(self):
        self.transports = []
        self.sinks = []

    # Fecha os sockets de teste e propaga falhas das threads.
    def tearDown(self):
        for transport in self.transports:
            transport.close()
        for sink in self.sinks:
            sink.close()
        for transport in self.transports:
            transport._runtime.raise_failure()

    # Cria um transporte de teste e regista-o para a limpeza.
    def transport(self, handler=None):
        transport = EventCast()
        self.transports.append(transport)
        transport.start(handler if handler is not None else lambda message, address: None)
        return transport

    # Cria um recetor UDP com tempo de espera limitado.
    def sink(self):
        sink = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sink.bind(("127.0.0.1", 0))
        sink.settimeout(1)
        self.sinks.append(sink)
        return sink

    # Verifica que o excesso fica em fila e que ACKs válidos libertam posições.
    def test_window_queues_excess_and_only_valid_acks_release_slots(self):
        sender = self.transport()
        sink = self.sink()
        address = sink.getsockname()
        warm_window(sender, address)
        for number in range(1, WINDOW_SIZE + 4):
            sender.send(EventKind.PUBLISH, address, TOPIC, number, 1, b"value=1")
        received = [decode_event(sink.recvfrom(65535)[0]).transmission_id for _ in range(WINDOW_SIZE)]
        self.assertEqual(received, list(range(1, WINDOW_SIZE + 1)))
        sink.settimeout(0.05)
        # Um ACK para dados ainda em fila não pode avançar a janela.
        sink.sendto(encode_event(EventMessage(EventKind.ACK, WINDOW_SIZE + 1)), ("127.0.0.1", sender.port))
        with self.assertRaises(socket.timeout):
            sink.recvfrom(65535)
        wrong_sender = self.sink()
        wrong_sender.sendto(encode_event(EventMessage(EventKind.ACK, 7)), ("127.0.0.1", sender.port))
        with self.assertRaises(socket.timeout):
            sink.recvfrom(65535)
        sink.sendto(encode_event(EventMessage(EventKind.ACK, 1)), ("127.0.0.1", sender.port))
        sink.settimeout(0.5)
        self.assertEqual(decode_event(sink.recvfrom(65535)[0]).transmission_id, WINDOW_SIZE + 1)
        with sender._lock:
            self.assertEqual(len(sender._send_windows[address].inflight), WINDOW_SIZE)
            self.assertEqual(len(sender._send_windows[address].queued), 2)

    # Verifica que só se reenviam dados em falta e que os dois IDs se mantêm.
    def test_retransmission_is_selective_and_preserves_both_identifiers(self):
        sender = self.transport()
        received = []
        transmitted = []
        receiver = EventCast()
        self.transports.append(receiver)
        original_send = sender._send_datagram
        dropped = False

        # Descarta o primeiro envio selecionado para criar uma lacuna.
        def send_with_loss(data, address):
            nonlocal dropped
            message = decode_event(data)
            transmitted.append(message)
            if message.publication_id == 2 and not dropped:
                dropped = True
                return
            original_send(data, address)

        # Recolhe e confirma os datagramas recebidos.
        def receive(message, address):
            received.append(message)
            receiver.acknowledge(message, address)

        receiver.start(receive)
        with patch.object(sender, "_send_datagram", side_effect=send_with_loss):
            for number in range(1, 6):
                sender.send(EventKind.PUBLISH, ("127.0.0.1", receiver.port), TOPIC, number, 1, b"value=1")
            sender.drain(3)
        self.assertTrue(sender.is_drained)
        self.assertEqual(Counter(message.publication_id for message in transmitted), Counter({1: 1, 2: 2, 3: 1, 4: 1, 5: 1}))
        self.assertEqual(Counter(message.publication_id for message in received), Counter(range(1, 6)))
        duplicate = [message for message in transmitted if message.publication_id == 2]
        self.assertEqual(duplicate[0], duplicate[1])

    # Verifica que dados retransmitidos não alimentam a estimativa do RTT.
    def test_retransmitted_packets_do_not_supply_rtt_samples(self):
        sender = self.transport()
        sink = self.sink()
        sink.settimeout(2)
        address = sink.getsockname()
        sender.send(EventKind.PUBLISH, address, TOPIC, 1, 1, b"value=1")
        first = sink.recvfrom(65535)[0]
        retransmitted = sink.recvfrom(65535)[0]
        self.assertEqual(first, retransmitted)
        with sender._lock:
            self.assertEqual(sender._send_windows[address].inflight[1].attempts, 2)
            self.assertEqual(sender._send_windows[address].inflight[1].retry_interval, min(MAX_RTO, 2 * INITIAL_RTO))
        sink.sendto(encode_event(EventMessage(EventKind.ACK, 1)), ("127.0.0.1", sender.port))
        sender.drain(1)
        with sender._lock:
            self.assertIsNone(sender._send_windows[address].estimator.srtt)
        sender.send(EventKind.PUBLISH, address, TOPIC, 2, 1, b"value=2")
        sink.recvfrom(65535)
        sink.sendto(encode_event(EventMessage(EventKind.ACK, 2)), ("127.0.0.1", sender.port))
        sender.drain(1)
        with sender._lock:
            self.assertIsNotNone(sender._send_windows[address].estimator.srtt)

    # Verifica que uma janela bloqueada deixa os outros destinos enviar.
    def test_a_full_window_does_not_block_another_destination(self):
        sender = self.transport()
        sink = self.sink()
        receiver = EventCast()
        self.transports.append(receiver)
        receiver.start(receiver.acknowledge)
        warm_window(sender, sink.getsockname())
        for number in range(1, WINDOW_SIZE + 5):
            sender.send(EventKind.DELIVER, sink.getsockname(), TOPIC, number, 1, b"value=1")
        for number in range(1, 6):
            sender.send(EventKind.DELIVER, ("127.0.0.1", receiver.port), TOPIC, number, 1, b"value=1")

        # Verifica se terminou todo o trabalho do destino que continua a responder.
        def healthy_drained():
            with sender._lock:
                return all(address == sink.getsockname() or not window.pending_count for address, window in sender._send_windows.items())

        self.assertTrue(wait_for(healthy_drained))
        with sender._lock:
            self.assertEqual(sender.pending_count, WINDOW_SIZE + 4)
        sender.discard(sink.getsockname())
        self.assertTrue(sender.is_drained)

    # Verifica que o drain limita a espera e que o fecho limpa a fila restante.
    def test_drain_limits_live_retries_and_close_discards_the_queue(self):
        sender = self.transport()
        sink = self.sink()
        warm_window(sender, sink.getsockname())
        for number in range(1, WINDOW_SIZE + 5):
            sender.send(EventKind.PUBLISH, sink.getsockname(), TOPIC, number, 1, b"value=1")
        started = time.monotonic()
        sender.drain(INITIAL_RTO + 0.2)
        elapsed = time.monotonic() - started
        self.assertGreaterEqual(elapsed, INITIAL_RTO + 0.15)
        self.assertLess(elapsed, INITIAL_RTO + 0.7)
        with sender._lock:
            self.assertEqual(sender.pending_count, WINDOW_SIZE + 4)
            self.assertEqual(sum(pending.attempts == 2 for pending in pending_transmissions(sender)), 1)
            self.assertEqual(sum(pending.attempts == 0 for pending in pending_transmissions(sender)), 4)
        sender.close()
        self.assertFalse(sender._sender_thread.is_alive())
        self.assertEqual(sender.pending_count, 0)
        self.assertTrue(sender.is_drained)

    # Verifica que a expulsão depende de progresso real nos ACKs.
    def test_expiry_uses_ack_progress_and_ignores_duplicate_acks(self):
        sender = self.transport()
        sink = self.sink()
        address = sink.getsockname()
        warm_window(sender, address)
        sender.send(EventKind.DELIVER, address, TOPIC, 1, 1, b"value=1")
        sender.send(EventKind.DELIVER, address, TOPIC, 2, 1, b"value=2")
        sink.recvfrom(65535)
        sink.recvfrom(65535)
        with patch("src.protocols.eventcast.transport.time.monotonic", return_value=100):
            sender._acknowledged(1, address)
        with patch("src.protocols.eventcast.transport.time.monotonic", return_value=100.5):
            sender._acknowledged(1, address)
            sender._acknowledged(999, address)
            self.assertFalse(sender.expire(address, 1))
        with patch("src.protocols.eventcast.transport.time.monotonic", return_value=101.01):
            self.assertTrue(sender.expire(address, 1))
        self.assertTrue(sender.is_drained)
        self.assertFalse(sender.expire(address, 0))


    # Verifica que uma entrega após inatividade inicia um novo prazo de expulsão.
    def test_new_delivery_after_idle_starts_a_fresh_eviction_deadline(self):
        sender = self.transport()
        sink = self.sink()
        address = sink.getsockname()
        sender.send(EventKind.DELIVER, address, TOPIC, 1, 1, b"value=1")
        sink.recvfrom(65535)
        with sender._lock, patch("src.protocols.eventcast.transport.time.monotonic", return_value=90):
            sender._acknowledged(1, address)
            self.assertIsNone(sender._send_windows[address].last_progress)
        with sender._lock, patch("src.protocols.eventcast.transport.time.monotonic", return_value=100):
            self.assertFalse(sender.expire(address, 1))
            sender.send(EventKind.DELIVER, address, TOPIC, 2, 1, b"value=2")
            self.assertEqual(sender._send_windows[address].last_progress, 100)
            self.assertFalse(sender.expire(address, 1))
        with sender._lock, patch("src.protocols.eventcast.transport.time.monotonic", return_value=100.5):
            self.assertFalse(sender.expire(address, 1))
