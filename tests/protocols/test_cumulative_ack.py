import socket
import threading
import time
import unittest
from unittest.mock import patch

from src.protocols.errors import ProtocolError
from src.protocols.eventcast.messages import EventKind, EventMessage, decode_event, encode_event
from src.protocols.eventcast.transport import ACK_DELAY, EventCast
from tests.support.eventcast import warm_window


TOPIC = "north/station7/temperature"


# Testa ACKs cumulativos, seletivos e agrupados sobre UDP.
class CumulativeAckTests(unittest.TestCase):
    # Inicializa as listas de sockets e transportes do teste.
    def setUp(self):
        self.transports = []
        self.sockets = []

    # Fecha os recursos do teste e propaga as falhas do transporte.
    def tearDown(self):
        for transport in self.transports:
            transport.close()
            transport._runtime.raise_failure()
        for sink in self.sockets:
            sink.close()

    # Cria um transporte EventCast gerido pelo teste.
    def transport(self, handler=None):
        transport = EventCast()
        self.transports.append(transport)
        if handler is not None:
            transport.start(handler)
        return transport

    # Associa um socket UDP para injetar ou observar datagramas de teste.
    def sink(self):
        sink = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sink.bind(("127.0.0.1", 0))
        sink.settimeout(0.5)
        self.sockets.append(sink)
        return sink

    # Verifica o formato com base cumulativa zero e o bit seletivo mais alto.
    def test_ack_encoding_zero_base_and_highest_mask_bit(self):
        ack = EventMessage(EventKind.ACK, 0, ack_mask=0x80000002)
        binary = b"\x80\x00\x00\x00\x00\x80\x00\x00\x02"
        self.assertEqual(encode_event(ack), binary)
        self.assertEqual(decode_event(binary), ack)
        for length in range(9):
            with self.assertRaises(ProtocolError):
                decode_event(binary[:length])
        with self.assertRaises(ProtocolError):
            decode_event(binary + b"\x00")
        for mask in (-1, 2 ** 32):
            with self.assertRaises(ProtocolError):
                encode_event(EventMessage(EventKind.ACK, 0, ack_mask=mask))

    # Verifica a máscara após fechar uma lacuna ou receber uma repetição.
    def test_out_of_order_receipts_close_the_gap_and_repeat_the_current_ack(self):
        receiver = self.transport()
        address = ("127.0.0.1", 40000)
        snapshots = []
        with patch.object(receiver, "_send_datagram", side_effect=lambda data, target: snapshots.append(decode_event(data))):
            for sequence in (1, 2, 4, 5, 3, 2):
                receiver.acknowledge(EventMessage(EventKind.DELIVER, sequence, sequence, 1, TOPIC), address)
        self.assertEqual([(ack.transmission_id, ack.ack_mask) for ack in snapshots], [(2, 0), (2, 2), (2, 6), (5, 0), (5, 0)])

    # Verifica que ACKs seletivos não fazem avançar a janela se faltar a base.
    def test_selective_acks_do_not_move_the_window_past_a_missing_base(self):
        sender = self.transport(lambda message, address: None)
        sink = self.sink()
        address = sink.getsockname()
        warm_window(sender, address)
        for number in range(1, 41):
            sender.send(EventKind.PUBLISH, address, TOPIC, number, 1, b"value")
        self.assertEqual([decode_event(sink.recvfrom(65535)[0]).transmission_id for _ in range(32)], list(range(1, 33)))
        sender._acknowledged(0, address, 0xFFFFFFFE)
        with sender._lock:
            self.assertEqual(len(sender._send_windows[address].inflight), 1)
            self.assertEqual(len(sender._send_windows[address].queued), 8)
        # A lacuna é retransmitida cedo e os novos envios respeitam a janela.
        self.assertEqual(decode_event(sink.recvfrom(65535)[0]).transmission_id, 1)
        sink.settimeout(0.05)
        with self.assertRaises(socket.timeout):
            sink.recvfrom(65535)
        sender._acknowledged(32, address)
        sink.settimeout(0.5)
        self.assertEqual([decode_event(sink.recvfrom(65535)[0]).transmission_id for _ in range(8)], list(range(33, 41)))

    # Verifica que ACKs irrelevantes não confirmam dados nem renovam o prazo.
    def test_future_wrong_peer_and_duplicate_ack_do_not_confirm_or_refresh(self):
        sender = self.transport(lambda message, address: None)
        sink = self.sink()
        address = sink.getsockname()
        warm_window(sender, address)
        for number in (1, 2):
            sender.send(EventKind.PUBLISH, address, TOPIC, number, 1, b"value")
            sink.recvfrom(65535)
        with sender._lock:
            progress = sender._send_windows[address].last_progress
        sender._acknowledged(3, address)
        sender._acknowledged(0, address, 1 << 2)
        sender._acknowledged(2, (address[0], address[1] + 1))
        with sender._lock:
            self.assertEqual(sender.pending_count, 2)
            self.assertEqual(sender._send_windows[address].last_progress, progress)
        sender._acknowledged(1, address)
        with sender._lock:
            progress = sender._send_windows[address].last_progress
        sender._acknowledged(1, address)
        sender._acknowledged(0, address, 1)
        with sender._lock:
            self.assertEqual(sender.pending_count, 1)
            self.assertEqual(sender._send_windows[address].last_progress, progress)

    # Verifica que cada destino UDP tem uma sequência independente.
    def test_destinations_have_independent_sequences(self):
        sender = self.transport(lambda message, address: None)
        first, second = self.sink(), self.sink()
        for sink in (first, second):
            warm_window(sender, sink.getsockname())
        for number in (1, 2):
            for sink in (first, second):
                sender.send(EventKind.DELIVER, sink.getsockname(), TOPIC, number, 1, b"value")
                self.assertEqual(decode_event(sink.recvfrom(65535)[0]).transmission_id, number)
        sender._acknowledged(2, first.getsockname())
        with sender._lock:
            self.assertEqual({address for address, window in sender._send_windows.items() if window.pending_count}, {second.getsockname()})

    # Verifica que o cancelamento preserva as transmissões já numeradas.
    def test_cancellation_keeps_sent_entries_and_assigns_no_sequence_to_removed_queue(self):
        sender = self.transport(lambda message, address: None)
        sink = self.sink()
        address = sink.getsockname()
        warm_window(sender, address)
        retained = "south/station1/temperature"
        for number in range(1, 36):
            sender.send(EventKind.DELIVER, address, retained if number == 34 else TOPIC, number, 1, b"value")
        for _ in range(32):
            sink.recvfrom(65535)
        sender.discard(address, lambda message: message.topic == retained)
        with sender._lock:
            self.assertEqual(len(sender._send_windows[address].inflight), 32)
            self.assertEqual(len(sender._send_windows[address].queued), 1)
        sender._acknowledged(32, address)
        message = decode_event(sink.recvfrom(65535)[0])
        self.assertEqual((message.transmission_id, message.publication_id), (33, 34))
        sender._acknowledged(33, address)
        sender.send(EventKind.DELIVER, address, retained, 36, 1, b"value")
        self.assertEqual(decode_event(sink.recvfrom(65535)[0]).transmission_id, 34)

    # Verifica que um ACK cumulativo posterior recupera uma confirmação perdida.
    def test_later_cumulative_ack_recovers_a_lost_ack_without_retransmission(self):
        sender = self.transport(lambda message, address: None)
        receiver = self.transport()
        warm_window(sender, ("127.0.0.1", receiver.port))
        received = []
        acknowledgments = []
        first_ack = threading.Event()
        original = receiver._send_datagram

        # Descarta o primeiro ACK para forçar a recuperação por confirmações posteriores.
        def send_ack(data, address):
            acknowledgments.append(decode_event(data))
            if len(acknowledgments) > 1:
                original(data, address)
            else:
                first_ack.set()

        # Regista a receção e confirma-a segundo as regras do transporte.
        def receive(message, address):
            received.append(message.transmission_id)
            receiver.acknowledge(message, address)

        receiver.start(receive)
        with patch.object(receiver, "_send_datagram", side_effect=send_ack):
            for number in (1, 2):
                sender.send(EventKind.PUBLISH, ("127.0.0.1", receiver.port), TOPIC, number, 1, b"value")
                if number == 1:
                    self.assertTrue(first_ack.wait(0.5))
            sender.drain(0.5)
        self.assertTrue(sender.is_drained)
        self.assertEqual(received, [1, 2])
        self.assertEqual([ack.transmission_id for ack in acknowledgments], [1, 2])

    # Verifica que perder o último ACK provoca uma repetição visível em G1.
    def test_lost_final_ack_still_retransmits_and_g1_receives_the_repeat(self):
        sender = self.transport(lambda message, address: None)
        receiver = self.transport()
        received = []
        original = receiver._send_datagram

        # Descarta o primeiro ACK e confirma a retransmissão.
        def send_ack(data, address):
            if len(received) > 1:
                original(data, address)

        # Regista todas as entregas, incluindo o envio repetido.
        def receive(message, address):
            received.append(message)
            receiver.acknowledge(message, address)

        receiver.start(receive)
        with patch.object(receiver, "_send_datagram", side_effect=send_ack):
            sender.send(EventKind.PUBLISH, ("127.0.0.1", receiver.port), TOPIC, 1, 1, b"value")
            sender.drain(2)
        self.assertTrue(sender.is_drained)
        self.assertEqual(len(received), 2)
        self.assertEqual(received[0], received[1])

    # Verifica que duas receções consecutivas partilham um ACK.
    def test_two_in_order_receipts_produce_one_ack(self):
        receiver = self.transport()
        snapshots = []
        address = ("127.0.0.1", 40000)
        with patch.object(receiver, "_send_datagram", side_effect=lambda data, target: snapshots.append(decode_event(data))):
            receiver.acknowledge(EventMessage(EventKind.DELIVER, 1), address)
            self.assertEqual(snapshots, [])
            receiver.acknowledge(EventMessage(EventKind.DELIVER, 2), address)
            self.assertEqual([(ack.transmission_id, ack.ack_mask) for ack in snapshots], [(2, 0)])
            self.assertIsNone(receiver._receive_windows[address].ack_due_at)

    # Verifica que o temporizador confirma uma receção isolada.
    def test_isolated_receipt_is_confirmed_by_the_timer(self):
        receiver = self.transport(lambda message, address: None)
        sink = self.sink()
        started = time.monotonic()
        receiver.acknowledge(EventMessage(EventKind.DELIVER, 1), sink.getsockname())
        ack = decode_event(sink.recvfrom(65535)[0])
        self.assertEqual((ack.transmission_id, ack.ack_mask), (1, 0))
        self.assertGreaterEqual(time.monotonic() - started, ACK_DELAY * 0.7)

    # Verifica que novos dados em ordem mantêm o prazo de ACK inicial.
    def test_receipts_do_not_postpone_the_first_deadline(self):
        receiver = self.transport()
        address = ("127.0.0.1", 40000)
        with patch("src.protocols.eventcast.transport.ACK_EVERY", 4), patch("src.protocols.eventcast.transport.time.monotonic", return_value=100):
            receiver.acknowledge(EventMessage(EventKind.DELIVER, 1), address)
        with patch("src.protocols.eventcast.transport.ACK_EVERY", 4), patch("src.protocols.eventcast.transport.time.monotonic", return_value=100.01):
            receiver.acknowledge(EventMessage(EventKind.DELIVER, 2), address)
        self.assertEqual(receiver._receive_windows[address].ack_due_at, 100 + ACK_DELAY)

    # Verifica que uma lacuna e o seu preenchimento geram ACKs imediatos.
    def test_out_of_order_and_gap_closure_are_confirmed_immediately(self):
        receiver = self.transport()
        address = ("127.0.0.1", 40000)
        snapshots = []
        with patch.object(receiver, "_send_datagram", side_effect=lambda data, target: snapshots.append(decode_event(data))):
            receiver.acknowledge(EventMessage(EventKind.DELIVER, 2), address)
            self.assertEqual([(ack.transmission_id, ack.ack_mask) for ack in snapshots], [(0, 2)])
            receiver.acknowledge(EventMessage(EventKind.DELIVER, 1), address)
            self.assertEqual([(ack.transmission_id, ack.ack_mask) for ack in snapshots], [(0, 2), (2, 0)])

    # Verifica que o agrupamento é independente por endereço.
    def test_destinations_have_independent_ack_batches(self):
        receiver = self.transport()
        first, second = ("127.0.0.1", 40000), ("127.0.0.1", 40001)
        snapshots = []
        with patch.object(receiver, "_send_datagram", side_effect=lambda data, target: snapshots.append((target, decode_event(data)))):
            receiver.acknowledge(EventMessage(EventKind.DELIVER, 1), first)
            receiver.acknowledge(EventMessage(EventKind.DELIVER, 1), second)
            self.assertEqual(snapshots, [])
            receiver.acknowledge(EventMessage(EventKind.DELIVER, 2), second)
            self.assertEqual([(target, ack.transmission_id) for target, ack in snapshots], [(second, 2)])
            self.assertIsNotNone(receiver._receive_windows[first].ack_due_at)

    # Verifica que o fecho envia os ACKs pendentes e que o descarte os cancela.
    def test_close_flushes_a_pending_ack_and_discard_cancels_it(self):
        receiver = self.transport()
        first, second = self.sink(), self.sink()
        receiver.acknowledge(EventMessage(EventKind.DELIVER, 1), first.getsockname())
        receiver.acknowledge(EventMessage(EventKind.DELIVER, 1), second.getsockname())
        receiver.discard(first.getsockname())
        receiver.close()
        self.assertEqual(decode_event(second.recvfrom(65535)[0]).transmission_id, 1)
        first.settimeout(0.05)
        with self.assertRaises(socket.timeout):
            first.recvfrom(65535)

    # Verifica que agrupar ACKs reduz o tráfego num lote sem perdas.
    def test_burst_reduces_ack_datagrams_without_retransmissions(self):
        sender = self.transport(lambda message, address: None)
        receiver = self.transport()
        warm_window(sender, ("127.0.0.1", receiver.port))
        received = []
        acknowledgments = []
        original = receiver._send_datagram

        # Conta os ACKs emitidos durante o lote.
        def send_ack(data, address):
            acknowledgments.append(decode_event(data))
            original(data, address)

        # Recolhe os dados recebidos e confirma-os com agrupamento.
        def receive(message, address):
            received.append(message.transmission_id)
            receiver.acknowledge(message, address)

        receiver.start(receive)
        with patch("src.protocols.eventcast.transport.ACK_DELAY", 0.5), patch.object(receiver, "_send_datagram", side_effect=send_ack):
            for number in range(1, 5):
                sender.send(EventKind.PUBLISH, ("127.0.0.1", receiver.port), TOPIC, number, 1, b"value")
            sender.drain(0.8)
        self.assertTrue(sender.is_drained)
        self.assertEqual(received, [1, 2, 3, 4])
        self.assertEqual([ack.transmission_id for ack in acknowledgments], [2, 4])
