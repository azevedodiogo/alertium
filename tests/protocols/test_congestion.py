from collections import Counter
import socket
import time
import unittest
from unittest.mock import patch

from src.protocols.eventcast.messages import EventKind, EventMessage, decode_event, encode_event
from src.protocols.eventcast.reliability import CongestionControl, WINDOW_SIZE
from src.protocols.eventcast.transport import EventCast
from tests.support.waiting import wait_for


TOPIC = "north/station7/temperature"


# Testa Slow Start, congestion avoidance e transições de recuperação.
class CongestionControlTests(unittest.TestCase):
    # Verifica o crescimento exponencial até ao limiar e o aditivo a seguir.
    def test_slow_start_reaches_the_threshold_then_grows_linearly(self):
        control = CongestionControl()
        self.assertEqual((control.cwnd, control.ssthresh, control.window), (1, 16, 1))
        cumulative = 0
        for count, expected in ((1, 2), (2, 4), (4, 8), (8, 16)):
            cumulative += count
            control.acknowledged(count, cumulative)
            self.assertEqual(control.cwnd, expected)
        control.acknowledged(16, 31)
        self.assertGreater(control.cwnd, 16.9)
        self.assertLess(control.cwnd, 17.1)

    # Verifica que confirmar o mesmo número de envios faz crescer a janela igualmente.
    def test_grouped_and_individual_confirmations_grow_the_same_amount(self):
        for initial in (1, 16):
            grouped = CongestionControl(cwnd=initial)
            individual = CongestionControl(cwnd=initial)
            grouped.acknowledged(4, 4)
            for cumulative in range(1, 5):
                individual.acknowledged(1, cumulative)
            self.assertEqual(grouped.cwnd, individual.cwnd)
            grouped.acknowledged(0, 4)
            self.assertEqual(grouped.cwnd, individual.cwnd)

    # Verifica que congestion avoidance respeita a janela do protocolo.
    def test_congestion_avoidance_is_capped_by_the_protocol_window(self):
        control = CongestionControl(cwnd=8, ssthresh=8)
        control.acknowledged(8, 8)
        self.assertGreater(control.cwnd, 8.8)
        self.assertLess(control.cwnd, 9.1)
        control.acknowledged(2000, 2008)
        self.assertEqual((control.cwnd, control.window), (WINDOW_SIZE, WINDOW_SIZE))

    # Verifica que a recuperação rápida reduz o limiar uma vez por grupo de envios.
    def test_fast_loss_halves_once_until_the_original_flight_is_confirmed(self):
        control = CongestionControl(cwnd=16)
        control.lost(32, timeout=False)
        self.assertEqual((control.cwnd, control.ssthresh), (8, 8))
        control.lost(32, timeout=False)
        control.acknowledged(3, 7)
        self.assertEqual(control.cwnd, 8)
        control.acknowledged(10, 32)
        self.assertIsNone(control.recovery_until)
        self.assertEqual(control.cwnd, 8)
        control.acknowledged(1, 33)
        self.assertEqual(control.cwnd, 8.125)

    # Verifica que o timeout reinicia Slow Start sem voltar a reduzir o limiar.
    def test_timeout_restarts_slow_start_without_repeatedly_halving_the_threshold(self):
        control = CongestionControl(cwnd=16)
        control.lost(32, timeout=True)
        self.assertEqual((control.cwnd, control.ssthresh), (1, 8))
        control.lost(32, timeout=True)
        control.lost(32, timeout=False)
        self.assertEqual((control.cwnd, control.ssthresh), (1, 8))
        control.acknowledged(10, 31)
        self.assertEqual(control.cwnd, 1)
        control.acknowledged(1, 32)
        control.acknowledged(1, 33)
        self.assertEqual(control.cwnd, 2)
        control.lost(34, timeout=True)
        self.assertEqual((control.cwnd, control.ssthresh), (1, 2))

    # Verifica que um timeout durante a recuperação rápida reduz a janela a um.
    def test_timeout_during_fast_loss_recovery_resets_the_window_to_one(self):
        control = CongestionControl(cwnd=16)
        control.lost(32, timeout=False)
        control.lost(32, timeout=True)
        self.assertEqual((control.cwnd, control.ssthresh), (1, 8))


# Testa as decisões de congestionamento com envios e ACKs reais por UDP.
class CongestionTransportTests(unittest.TestCase):
    # Inicializa as listas de transportes e sockets usados no teste.
    def setUp(self):
        self.transports = []
        self.sockets = []

    # Fecha os transportes do teste e propaga as suas falhas.
    def tearDown(self):
        for transport in self.transports:
            transport.close()
            transport._runtime.raise_failure()
        for sink in self.sockets:
            sink.close()

    # Cria um transporte EventCast gerido pelo teste.
    def transport(self):
        transport = EventCast()
        self.transports.append(transport)
        return transport

    # Associa um socket UDP isolado para observar ou enviar datagramas de teste.
    def sink(self):
        sink = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sink.bind(("127.0.0.1", 0))
        sink.settimeout(1)
        self.sockets.append(sink)
        return sink

    # Coloca um lote de dados em fila para o destino.
    def queue(self, sender, address, count, cwnd=1):
        for number in range(1, count + 1):
            sender.send(EventKind.DELIVER, address, TOPIC, number, 1, b"value")
        sender._send_windows[address].congestion.cwnd = cwnd
        sender._send_windows[address].estimator.rto = 10

    # Lê e descodifica a quantidade pedida de datagramas.
    def receive(self, sink, count):
        return [decode_event(sink.recvfrom(65535)[0]).transmission_id for _ in range(count)]

    # Verifica que o socket não recebe datagramas durante o intervalo observado.
    def assert_no_datagram(self, sink):
        sink.settimeout(0.05)
        with self.assertRaises(socket.timeout):
            sink.recvfrom(65535)
        sink.settimeout(1)

    # Envia um ACK cumulativo ou seletivo a partir do socket do destino.
    def ack(self, sender, sink, cumulative):
        sink.sendto(encode_event(EventMessage(EventKind.ACK, cumulative)), ("127.0.0.1", sender.port))

    # Observa grupos de um, dois e quatro envios à medida que chegam ACKs cumulativos.
    def test_startup_sends_one_then_two_then_four_with_real_cumulative_acks(self):
        sender, sink = self.transport(), self.sink()
        address = sink.getsockname()
        self.queue(sender, address, 12)
        sender.start(lambda message, source: None)
        self.assertEqual(self.receive(sink, 1), [1])
        self.assert_no_datagram(sink)
        self.ack(sender, sink, 1)
        self.assertEqual(self.receive(sink, 2), [2, 3])
        self.assert_no_datagram(sink)
        self.ack(sender, sink, 3)
        self.assertEqual(self.receive(sink, 4), [4, 5, 6, 7])
        with sender._lock:
            self.assertEqual(sender._send_windows[address].congestion.cwnd, 4)
            self.assertEqual(len(sender._send_windows[address].queued), 5)

    # Verifica que confirmações antigas ou inválidas não alteram a janela.
    def test_invalid_and_repeated_acks_do_not_grow_the_window(self):
        sender, sink = self.transport(), self.sink()
        address = sink.getsockname()
        self.queue(sender, address, 1)
        sender.start(lambda message, source: None)
        self.receive(sink, 1)
        sender._acknowledged(2, address)
        sender._acknowledged(0, address, 2)
        sender._acknowledged(1, ("127.0.0.1", 1))
        self.assertEqual(sender._send_windows[address].congestion.cwnd, 1)
        sender._acknowledged(1, address)
        sender._acknowledged(1, address)
        self.assertEqual(sender._send_windows[address].congestion.cwnd, 2)

    # Verifica que Fast Retransmit ajusta a janela antes de enviar dados novos.
    def test_fast_retransmit_reduces_the_window_before_sending_more_data(self):
        sender, sink = self.transport(), self.sink()
        address = sink.getsockname()
        self.queue(sender, address, 20, cwnd=16)
        sender.start(lambda message, source: None)
        self.assertEqual(self.receive(sink, 16), list(range(1, 17)))
        sender._acknowledged(0, address, 0b1110)
        self.assertEqual(self.receive(sink, 1), [1])
        with sender._lock:
            control = sender._send_windows[address].congestion
            self.assertEqual(control.cwnd, control.ssthresh)
            self.assertEqual(control.window, 8)
            self.assertEqual(len(sender._send_windows[address].queued), 4)
        self.assert_no_datagram(sink)
        sender._acknowledged(16, address)
        self.assertEqual(self.receive(sink, 4), [17, 18, 19, 20])

    # Verifica que a recuperação por timeout trata um envio expirado de cada vez.
    def test_expired_window_is_recovered_one_at_a_time_without_a_retry_burst(self):
        sender, sink = self.transport(), self.sink()
        address = sink.getsockname()
        self.queue(sender, address, 12, cwnd=8)
        sender.start(lambda message, source: None)
        self.receive(sink, 8)
        with sender._changed:
            for key in sender._send_windows[address].inflight:
                sender._send_windows[address].inflight[key].retry_at = time.monotonic() - 1
            sender._schedule(address, time.monotonic())
        self.assertEqual(self.receive(sink, 1), [1])
        self.assert_no_datagram(sink)
        for sequence in range(1, 8):
            self.ack(sender, sink, sequence)
            self.assertEqual(self.receive(sink, 1), [sequence + 1])
            with sender._lock:
                control = sender._send_windows[address].congestion
                self.assertEqual((control.cwnd, control.ssthresh), (1, 4))
                self.assertEqual(len(sender._send_windows[address].queued), 4)
        self.ack(sender, sink, 8)
        self.assertEqual(self.receive(sink, 1), [9])
        self.assert_no_datagram(sink)

    # Verifica o isolamento do congestionamento e a limpeza do destino fechado.
    def test_recovery_of_one_destination_does_not_limit_another_and_close_resets_state(self):
        sender, sink, receiver = self.transport(), self.sink(), self.transport()
        stalled = sink.getsockname()
        healthy = ("127.0.0.1", receiver.port)
        received = []

        # Confirma os dados no destino que continua a responder.
        def receive(message, address):
            received.append(message.transmission_id)
            receiver.acknowledge(message, address)

        receiver.start(receive)
        self.queue(sender, stalled, 12, cwnd=8)
        self.queue(sender, healthy, 12)
        sender.start(lambda message, source: None)
        self.receive(sink, 8)
        with sender._changed:
            for key in sender._send_windows[stalled].inflight:
                sender._send_windows[stalled].inflight[key].retry_at = time.monotonic() - 1
            sender._schedule(stalled, time.monotonic())
        self.assertEqual(self.receive(sink, 1), [1])
        self.assertTrue(wait_for(lambda: len(received) == 12))
        self.assertTrue(wait_for(lambda: not sender._send_windows[healthy].inflight))
        with sender._lock:
            self.assertEqual(sender._send_windows[stalled].congestion.cwnd, 1)
            self.assertGreater(sender._send_windows[healthy].congestion.cwnd, 1)
        sender.discard(stalled)
        self.assertTrue(sender.is_drained)
        sender.send(EventKind.DELIVER, stalled, TOPIC, 13, 1, b"value")
        with sender._lock:
            self.assertEqual(sender._send_windows[stalled].congestion.cwnd, 1)
            self.assertIsNone(sender._send_windows[stalled].congestion.recovery_until)
            self.assertIsNone(sender._send_windows[stalled].timeout_pending)

    # Verifica a recuperação de um envio pendente quando se perde o ACK agrupado.
    def test_initial_window_one_recovers_a_lost_delayed_ack(self):
        sender, receiver = self.transport(), self.transport()
        address = ("127.0.0.1", receiver.port)
        self.queue(sender, address, 4)
        sender._send_windows[address].estimator.rto = 0.2
        received = []
        acknowledgments = []
        original_send = receiver._send_datagram

        # Trata um datagrama recebido e agenda o ACK pela regra habitual.
        def receive(message, source):
            received.append(message.transmission_id)
            receiver.acknowledge(message, source)

        # Descarta o ACK inicial e envia normalmente as confirmações seguintes.
        def send_ack(data, target):
            acknowledgments.append(decode_event(data))
            if len(acknowledgments) > 1:
                original_send(data, target)

        receiver.start(receive)
        with patch.object(receiver, "_send_datagram", side_effect=send_ack):
            sender.start(lambda message, source: None)
            sender.drain(2)
        self.assertTrue(sender.is_drained)
        self.assertEqual(Counter(received), Counter({1: 2, 2: 1, 3: 1, 4: 1}))
