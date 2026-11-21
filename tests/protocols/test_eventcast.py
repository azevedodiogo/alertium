from concurrent.futures import ThreadPoolExecutor
import threading
import time
import unittest

from src.protocols.errors import ProtocolError
from src.protocols.eventcast.messages import EventKind, EventMessage, decode_event, encode_event
from src.protocols.eventcast.transport import EventCast


# Verifica o formato EventCast e o ciclo de vida do transporte.
class EventCastTests(unittest.TestCase):
    # Verifica que os IDs de transmissão e publicação ocupam campos distintos.
    def test_eventcast_keeps_hop_and_publication_ids_separate(self):
        message = EventMessage(EventKind.DELIVER, 17, 9001, 2, "north/station7/temperature", b"value=42")
        data = encode_event(message)
        self.assertEqual(data[:9], b"\x60\x00\x00\x00\x11\x00\x00\x23\x29")
        self.assertEqual(len(data), 13 + len(message.topic.encode("utf-8")) + len(message.payload))
        self.assertEqual(decode_event(data), message)
        with self.assertRaises(ProtocolError):
            decode_event(data[:-1])
        with self.assertRaises(ProtocolError):
            decode_event(data + b"extra")
        self.assertEqual(encode_event(EventMessage(EventKind.ACK, 17)), b"\x80\x00\x00\x00\x11" + bytes(4))

    # Verifica o byte de controlo e comprimentos em bytes de tópicos UTF-8.
    def test_eventcast_control_byte_and_utf8_byte_lengths(self):
        for kind, qos, header in (
            (EventKind.PUBLISH, 1, 0x00), (EventKind.PUBLISH, 2, 0x20),
            (EventKind.DELIVER, 1, 0x40), (EventKind.DELIVER, 2, 0x60),
            (EventKind.FORWARD, 1, 0xC0), (EventKind.FORWARD, 2, 0xE0),
        ):
            with self.subTest(kind=kind, qos=qos):
                message = EventMessage(kind, 1, 2, qos, "região/estação/temperatura", b"\x00\xff")
                data = encode_event(message)
                self.assertEqual(data[0], header)
                self.assertEqual(int.from_bytes(data[9:11], "big"), len(message.topic.encode("utf-8")))
                self.assertEqual(int.from_bytes(data[11:13], "big"), 2)
                self.assertEqual(decode_event(data), message)
                for length in range(len(data)):
                    with self.assertRaises(ProtocolError):
                        decode_event(data[:length])
        ack = EventMessage(EventKind.ACK, 17)
        self.assertEqual(decode_event(b"\xa0\x00\x00\x00\x11" + bytes(4)), ack)
        self.assertEqual(encode_event(EventMessage(EventKind.ACK, 17, qos=2))[0], 0x80)

    # Verifica a rejeição de campos reservados e IDs inválidos.
    def test_eventcast_rejects_reserved_fields_and_invalid_identifiers(self):
        data = encode_event(EventMessage(EventKind.PUBLISH, 1, 2, 1, "north/station7/temperature", b"value=1"))
        for mask in (1, 2, 4, 8, 16):
            with self.subTest(mask=mask), self.assertRaises(ProtocolError):
                decode_event(bytes([mask]) + data[1:])
        for transmission_id, publication_id in ((0, 1), (1, 0), (2 ** 32, 1), (1, 2 ** 32)):
            with self.subTest(transmission_id=transmission_id, publication_id=publication_id), self.assertRaises(ProtocolError):
                encode_event(EventMessage(EventKind.PUBLISH, transmission_id, publication_id, 1, "north/station7/temperature"))
        for invalid in (
            data[:1] + bytes(4) + data[5:], data[:5] + bytes(4) + data[9:],
            b"\x80\x00\x00\x00\x00", b"\x80\x00\x00\x00\x01\x00",
            data[:13] + b"\xff" + data[14:],
        ):
            with self.subTest(invalid=invalid), self.assertRaises(ProtocolError):
                decode_event(invalid)

    # Verifica os valores máximos dos IDs e o tamanho máximo do datagrama UDP.
    def test_eventcast_accepts_32_bit_limits_and_checks_udp_size(self):
        maximum = 2 ** 32 - 1
        topic = "north/station7/temperature"
        payload = b"x" * (65507 - 13 - len(topic))
        message = EventMessage(EventKind.FORWARD, maximum, maximum, 2, topic, payload)
        self.assertEqual(decode_event(encode_event(message)), message)
        with self.assertRaises(ProtocolError):
            encode_event(EventMessage(EventKind.PUBLISH, 1, 1, 1, topic, payload + b"x"))

    # Verifica que o drain termina no prazo quando não chegam ACKs.
    def test_drain_stops_at_its_deadline_without_an_ack(self):
        events = EventCast()
        try:
            events.send(EventKind.PUBLISH, ("127.0.0.1", 40001), "north/station7/temperature", 1, 1, b"value=1")
            before = time.monotonic()
            events.drain(0.02)
            self.assertLess(time.monotonic() - before, 0.5)
            self.assertEqual(events.pending_count, 1)
        finally:
            events.close()

    # Verifica que produtores concorrentes obtêm sequências distintas.
    def test_concurrent_udp_senders_get_distinct_transmission_ids(self):
        sender, receiver = EventCast(), EventCast()
        received = []

        # Lê e confirma os envios concorrentes a partir do socket recetor.
        def receive(message, address):
            received.append(message)
            receiver.acknowledge(message, address)

        sender.start()
        receiver.start(receive)
        try:
            # Coloca publicações em fila a partir de uma thread produtora.
            def publish(worker):
                for index in range(50):
                    sender.send(EventKind.PUBLISH, ("127.0.0.1", receiver.port), "north/station7/temperature", worker * 50 + index + 1, 1, b"value=1")

            with ThreadPoolExecutor(max_workers=4) as workers:
                list(workers.map(publish, range(4)))
            sender.drain(3)
            self.assertTrue(sender.is_drained)
            self.assertEqual({entry.transmission_id for entry in received}, set(range(1, 201)))
            self.assertEqual({entry.publication_id for entry in received}, set(range(1, 201)))
            self.assertEqual(len(received), 200)
        finally:
            sender.close()
            receiver.close()

    # Verifica que os ACKs recebidos desbloqueiam o drain.
    def test_udp_receiver_thread_wakes_drain_after_acknowledgements(self):
        sender = EventCast()
        receiver = EventCast()
        sender.start(lambda message, address: None)
        receiver.start(receiver.acknowledge)
        try:
            for number in range(1, 21):
                sender.send(
                    EventKind.PUBLISH, ("127.0.0.1", receiver.port),
                    "north/station7/temperature", number, 1, b"value=1",
                )
            sender.drain(1)
            with sender._lock:
                self.assertEqual(sender.pending_count, 0)
            self.assertFalse(sender._receiver_thread.daemon)
            self.assertFalse(receiver._receiver_thread.daemon)
        finally:
            sender.close()
            receiver.close()
        self.assertFalse(sender._receiver_thread.is_alive())
        self.assertFalse(receiver._receiver_thread.is_alive())

    # Verifica que o fecho espera pelo callback de receção que está em curso.
    def test_udp_shutdown_finishes_the_callback_before_closing_the_socket(self):
        sender = EventCast()
        receiver = EventCast()
        entered = threading.Event()
        release = threading.Event()

        # Mantém o callback bloqueado até o teste permitir a sua conclusão.
        def receive(message, address):
            entered.set()
            if not release.wait(2):
                raise TimeoutError("Test callback was not released")
            receiver.acknowledge(message, address)

        sender.start(lambda message, address: None)
        receiver.start(receive)
        try:
            sender.send(
                EventKind.PUBLISH, ("127.0.0.1", receiver.port),
                "north/station7/temperature", 1, 1, b"value=1",
            )
            self.assertTrue(entered.wait(1))
            with ThreadPoolExecutor(max_workers=1) as worker:
                closing = worker.submit(receiver.close)
                self.assertTrue(receiver._closed.wait(1))
                release.set()
                closing.result(timeout=2)
            sender.drain(1)
            self.assertTrue(sender.is_drained)
            receiver._runtime.raise_failure()
        finally:
            release.set()
            receiver.close()
            sender.close()
