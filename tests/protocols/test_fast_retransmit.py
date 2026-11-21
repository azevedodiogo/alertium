from collections import Counter
import socket
import unittest
from unittest.mock import patch

from src.protocols.eventcast.messages import EventKind, decode_event
from src.protocols.eventcast.transport import EventCast
from tests.support.eventcast import pending_transmissions, warm_window


TOPIC = "north/station7/temperature"


# Testa Fast Retransmit seletivo com ACKs reais por UDP.
class FastRetransmitTests(unittest.TestCase):
    # Regista os recursos usados em cada cenário de retransmissão.
    def setUp(self):
        self.transports = []
        self.sockets = []

    # Fecha os extremos de teste e propaga erros de execução em segundo plano.
    def tearDown(self):
        for transport in self.transports:
            transport.close()
            transport._runtime.raise_failure()
        for sink in self.sockets:
            sink.close()

    # Cria um transporte gerido pelo teste.
    def transport(self):
        transport = EventCast()
        self.transports.append(transport)
        return transport

    # Associa um socket UDP para servir de recetor.
    def sink(self):
        sink = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sink.bind(("127.0.0.1", 0))
        sink.settimeout(1)
        self.sockets.append(sink)
        return sink

    # Coloca em fila os dados do cenário de perda escolhido.
    def queue(self, sender, address, count, kind=EventKind.PUBLISH, rto=10):
        warm_window(sender, address)
        for number in range(1, count + 1):
            sender.send(kind, address, TOPIC, number, 1, b"value")
        sender._send_windows[address].estimator.rto = rto

    # Inicia o emissor com uma janela já aberta para testar reenvios.
    def start_sender(self, count=5):
        sender, sink = self.transport(), self.sink()
        self.queue(sender, sink.getsockname(), count)
        sender.start(lambda message, address: None)
        originals = [sink.recvfrom(65535)[0] for _ in range(count)]
        self.assertEqual([decode_event(data).transmission_id for data in originals], list(range(1, count + 1)))
        return sender, sink, originals

    # Verifica que o socket não recebeu outro datagrama.
    def assert_no_datagram(self, sink):
        sink.settimeout(0.05)
        with self.assertRaises(socket.timeout):
            sink.recvfrom(65535)
        sink.settimeout(1)

    # Verifica que confirmações posteriores recuperam uma perda nos dois saltos.
    def test_lost_data_is_recovered_before_timeout_on_both_hops(self):
        for kind in (EventKind.PUBLISH, EventKind.DELIVER):
            with self.subTest(kind=kind):
                sender, receiver = self.transport(), self.transport()
                address = ("127.0.0.1", receiver.port)
                self.queue(sender, address, 4, kind)
                estimator = sender._send_windows[address].estimator
                transmissions = []
                received = []
                original_send = sender._send_datagram

                # Descarta a transmissão inicial escolhida e regista os restantes envios.
                def send_with_loss(data, target):
                    message = decode_event(data)
                    transmissions.append(data)
                    if message.transmission_id == 1 and sum(decode_event(packet).transmission_id == 1 for packet in transmissions) == 1:
                        return
                    original_send(data, target)

                # Regista os dados aceites e gera o ACK normal do recetor.
                def receive(message, source):
                    received.append(message.transmission_id)
                    receiver.acknowledge(message, source)

                receiver.start(receive)
                with patch.object(sender, "_send_datagram", side_effect=send_with_loss), patch.object(estimator, "observe", wraps=estimator.observe) as observe:
                    sender.start(lambda message, source: None)
                    # O timeout original de 10 s é superior ao prazo desta espera.
                    sender.drain(2)
                    self.assertTrue(sender.is_drained)
                    # O ACK da retransmissão rápida está sujeito à regra de Karn.
                    self.assertEqual(observe.call_count, 3)
                self.assertEqual(Counter(decode_event(data).transmission_id for data in transmissions), Counter({1: 2, 2: 1, 3: 1, 4: 1}))
                self.assertEqual(received, [2, 3, 4, 1])
                repeats = [data for data in transmissions if decode_event(data).transmission_id == 1]
                self.assertEqual(repeats[0], repeats[1])

    # Verifica que um ACK repetido não acrescenta indícios de perda.
    def test_duplicate_ack_packets_do_not_count_as_new_evidence(self):
        sender, sink, originals = self.start_sender()
        address = sink.getsockname()
        for _ in range(10):
            sender._acknowledged(0, address, 0b10)
        self.assert_no_datagram(sink)
        sender._acknowledged(0, address, 0b110)
        self.assert_no_datagram(sink)
        sender._acknowledged(0, address, 0b1110)
        self.assertEqual(sink.recvfrom(65535)[0], originals[0])

    # Verifica que um ACK seletivo pode confirmar três receções posteriores distintas.
    def test_one_ack_can_supply_three_distinct_later_receipts(self):
        sender, sink, originals = self.start_sender()
        sender._acknowledged(0, sink.getsockname(), 0b1110)
        self.assertEqual(sink.recvfrom(65535)[0], originals[0])

    # Verifica que confirmações sucessivas só provocam a retransmissão prevista.
    def test_more_evidence_and_repeated_acks_do_not_cause_a_retransmission_storm(self):
        sender, sink, originals = self.start_sender(7)
        address = sink.getsockname()
        sender._acknowledged(0, address, 0b1110)
        self.assertEqual(sink.recvfrom(65535)[0], originals[0])
        sender._acknowledged(0, address, 0b1111110)
        for _ in range(10):
            sender._acknowledged(0, address, 0b1111110)
        self.assert_no_datagram(sink)

    # Verifica a recuperação seletiva de várias lacunas.
    def test_multiple_gaps_are_retransmitted_selectively(self):
        sender, sink, originals = self.start_sender(7)
        # Chegaram 2, 5, 6 e 7, com três receções posteriores às lacunas 1, 3 e 4.
        sender._acknowledged(0, sink.getsockname(), 0b1110010)
        retransmitted = [sink.recvfrom(65535)[0] for _ in range(3)]
        self.assertEqual(set(retransmitted), {originals[0], originals[2], originals[3]})
        self.assert_no_datagram(sink)

    # Verifica que ACKs inválidos ou de outros destinos não provocam reenvio.
    def test_wrong_peer_future_sequences_and_other_destinations_are_isolated(self):
        sender, first, second = self.transport(), self.sink(), self.sink()
        for sink in (first, second):
            self.queue(sender, sink.getsockname(), 4)
        sender.start(lambda message, address: None)
        for sink in (first, second):
            for _ in range(4):
                sink.recvfrom(65535)
        sender._acknowledged(0, ("127.0.0.1", 1), 0b1110)
        # Uma máscara que confirma uma quinta sequência nunca enviada é rejeitada.
        sender._acknowledged(0, first.getsockname(), 0b11110)
        self.assert_no_datagram(first)
        sender._acknowledged(0, second.getsockname(), 0b1110)
        self.assertEqual(decode_event(second.recvfrom(65535)[0]).transmission_id, 1)
        self.assert_no_datagram(first)

    # Verifica que confirmar antes do prazo cancela o reenvio.
    def test_confirmation_before_scheduled_retransmission_cancels_it(self):
        sender, sink, _ = self.start_sender()
        with sender._lock:
            sender._acknowledged(0, sink.getsockname(), 0b1110)
            sender._acknowledged(4, sink.getsockname())
        self.assert_no_datagram(sink)

    # Verifica o recurso ao timeout e ao backoff após perder o reenvio rápido.
    def test_lost_fast_retransmission_falls_back_to_timeout_and_backoff(self):
        sender, receiver = self.transport(), self.transport()
        address = ("127.0.0.1", receiver.port)
        self.queue(sender, address, 4, rto=0.6)
        original_send = sender._send_datagram
        first_attempts = []

        # Descarta o envio original e o reenvio rápido da sequência selecionada.
        def send_with_losses(data, target):
            message = decode_event(data)
            if message.transmission_id == 1:
                pending = next(entry for entry in pending_transmissions(sender) if entry.message.transmission_id == 1)
                first_attempts.append((data, pending.retry_interval))
                if len(first_attempts) <= 2:
                    return
            original_send(data, target)

        receiver.start(receiver.acknowledge)
        with patch.object(sender, "_send_datagram", side_effect=send_with_losses):
            sender.start(lambda message, source: None)
            sender.drain(3)
        self.assertTrue(sender.is_drained)
        self.assertEqual(len(first_attempts), 3)
        self.assertEqual([timeout for _, timeout in first_attempts], [0.6, 0.6, 1.2])
        self.assertEqual(len({data for data, _ in first_attempts}), 1)
