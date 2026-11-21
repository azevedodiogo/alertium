from dataclasses import replace
import random
import socket
import threading
import unittest
from unittest.mock import patch

from src.protocols.errors import ProtocolError
from src.protocols.eventcast.messages import EventKind, EventMessage, decode_event, encode_event, prepare_event
from src.protocols.eventcast.reliability import SendWindow
from src.protocols.eventcast.transport import EventCast


TOPIC = "north/station7/temperature"


# Compara as operações otimizadas de fiabilidade com uma referência.
class ReliabilityEquivalenceTests(unittest.TestCase):
    # Compara a deteção de perdas por bits com a comparação de pares junto ao limite.
    def test_bounded_bitset_matches_pairwise_fast_retransmit_detection(self):
        for first in (1, 2 ** 32 - 32):
            window = SendWindow(next_sequence=first, cumulative_ack=first - 1)
            reference = {}
            prepared = prepare_event(EventKind.DELIVER, TOPIC, 42, 2, b"value")
            for _ in range(32):
                window.enqueue(prepared)
                pending = window.start_next()
                pending.attempts = 2 if pending.message.transmission_id % 5 == 0 else 1
                pending.last_sent_at = 10
                reference[pending.message.transmission_id] = [pending.attempts, 0, False]
            generator = random.Random(314)
            feedback = [(first - 1, 14), (first - 1, 14), (first, 6)]
            feedback.extend((first - 1 + generator.randrange(33), generator.getrandbits(32)) for _ in range(80))
            feedback.extend(((first + 30, 0), (first + 31, 0)))
            for cumulative, mask in feedback:
                if cumulative + mask.bit_length() < window.next_sequence or not mask:
                    confirmed = [sequence for sequence in reference if sequence <= cumulative or 0 <= sequence - cumulative - 1 < 32 and mask & (1 << (sequence - cumulative - 1))]
                    for sequence in confirmed:
                        del reference[sequence]
                    for sequence, values in reference.items():
                        if values[0] == 1:
                            values[1] += sum(later > sequence for later in confirmed)
                            values[2] = values[2] or values[1] >= 3
                window.acknowledge(cumulative, mask, 20)
                actual = {sequence: [pending.attempts, pending.later_ack_count, pending.fast_retransmit_pending] for sequence, pending in window.inflight.items()}
                self.assertEqual(actual, reference)

    # Verifica que a atribuição da sequência preserva o resto do modelo.
    def test_prepared_frames_keep_payload_and_ids_when_assigning_sequences(self):
        prepared = prepare_event(EventKind.DELIVER, "região/estação/temperatura", 42, 2, b"\x00\xff")
        self.assertEqual(prepared.message.transmission_id, 0)
        for sequence in (1, 2 ** 32 - 1):
            message, data = prepared.assign_sequence(sequence)
            self.assertEqual(decode_event(data), message)
            self.assertEqual(data, encode_event(replace(prepared.message, transmission_id=sequence)))
        self.assertEqual(prepared.message.transmission_id, 0)


# Testa agrupamento e agendamento de prazos com sockets reais.
class EfficientTransportTests(unittest.TestCase):
    # Cria um transporte e regista os sockets recetores do teste.
    def setUp(self):
        self.transport = EventCast()
        self.sinks = []

    # Fecha os sockets e propaga falhas das threads do transporte.
    def tearDown(self):
        self.transport.close()
        self.transport._runtime.raise_failure()
        for sink in self.sinks:
            sink.close()

    # Associa um socket UDP recetor com tempo de espera limitado.
    def sink(self):
        sink = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sink.bind(("127.0.0.1", 0))
        sink.settimeout(0.5)
        self.sinks.append(sink)
        return sink

    # Verifica a reutilização do modelo por QoS e as sequências por destino.
    def test_fanout_encodes_once_per_qos_and_assigns_sequences_per_peer(self):
        sinks = [self.sink() for _ in range(3)]
        recipients = [(sink.getsockname(), qos) for sink, qos in zip(sinks, (1, 2, 2))]
        with patch("src.protocols.eventcast.transport.prepare_event", wraps=prepare_event) as prepare:
            self.transport.send_many(EventKind.DELIVER, recipients, TOPIC, 42, b"value")
            self.assertEqual(prepare.call_count, 2)
        windows = self.transport._send_windows
        self.assertIs(windows[recipients[1][0]].queued[0].prepared, windows[recipients[2][0]].queued[0].prepared)
        self.transport.start()
        for sink, qos in zip(sinks, (1, 2, 2)):
            message = decode_event(sink.recvfrom(65535)[0])
            self.assertEqual((message.transmission_id, message.publication_id, message.qos, message.payload), (1, 42, qos, b"value"))

    # Verifica que um lote inválido deixa as filas dos destinos intactas.
    def test_invalid_batch_does_not_leave_partial_queues(self):
        address = self.sink().getsockname()
        with self.assertRaises(ProtocolError):
            self.transport.send_many(EventKind.DELIVER, [(address, 1), (address, 3)], TOPIC, 42, b"value")
        self.assertEqual(self.transport.pending_count, 0)
        self.assertEqual(self.transport._send_windows, {})

    # Verifica que agendar um ACK pode antecipar um reenvio posterior.
    def test_new_ack_deadline_wakes_sender_waiting_for_a_later_retry(self):
        destination, source = self.sink(), self.sink()
        self.transport.send(EventKind.DELIVER, destination.getsockname(), TOPIC, 42, 1, b"value")
        self.transport._send_windows[destination.getsockname()].estimator.rto = 10
        self.transport.start()
        destination.recvfrom(65535)
        self.transport.acknowledge(EventMessage(EventKind.PUBLISH, 1, 42, 1, TOPIC), source.getsockname())
        self.assertEqual(decode_event(source.recvfrom(65535)[0]).transmission_id, 1)

    # Verifica que o emissor inativo espera sem consultar a agenda repetidamente.
    def test_idle_sender_does_not_periodically_scan_peers(self):
        entered = threading.Event()
        original = self.transport._deadlines.next_deadline

        # Regista quando o emissor consulta o próximo prazo.
        def next_deadline():
            entered.set()
            return original()

        with patch.object(self.transport._deadlines, "next_deadline", side_effect=next_deadline) as inspect:
            self.transport.start()
            self.assertTrue(entered.wait(1))
            threading.Event().wait(0.15)
            self.assertLessEqual(inspect.call_count, 2)
