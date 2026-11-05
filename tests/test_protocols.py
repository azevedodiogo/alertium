from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
import socket
import tempfile
import threading
import time
import unittest
from unittest.mock import Mock, patch
import xml.etree.ElementTree as ET

from src.common.Config import read_config
from src.Broker import Broker
from src.common.EventCast import EventCast, EventKind, EventMessage, decode_event, encode_event
from src.common.Logger import Logger
from src.common.Messages import (
    ControlMessage, Function, Operation, ProtocolError, Role,
    decode_control, encode_control, matches_filter, valid_filter, valid_topic,
)
from src.common.SubControl import SessionState, SubControl, connect
from src.common.Runtime import Runtime


class ProtocolTests(unittest.TestCase):
    def test_broker_uses_registered_qos_instead_of_the_publish_flag(self):
        broker = object.__new__(Broker)
        broker.lock = threading.RLock()
        broker.events = Mock()
        publisher = Mock(state=SessionState.OPEN)
        subscriber = Mock(state=SessionState.OPEN, remote_udp=("127.0.0.1", 40002))
        address = ("127.0.0.1", 40001)
        topic = "north/station7/temperature"
        broker.endpoints = {address: publisher}
        broker.subscriptions = {subscriber: {"north/*": 1, "north/station7/*": 2}}
        for registered_qos in (1, 2):
            for wire_flag in (0, 1):
                with self.subTest(registered_qos=registered_qos, wire_flag=wire_flag):
                    broker.flows = {publisher: {topic: registered_qos}}
                    broker.events.reset_mock()
                    data = encode_event(EventMessage(EventKind.PUBLISH, 17, 42, 1, topic, b"value=42"))
                    message = decode_event(bytes([wire_flag << 5]) + data[1:])
                    broker._on_event(message, address)
                    broker.events.send.assert_called_once_with(
                        EventKind.DELIVER, subscriber.remote_udp, topic, 42, registered_qos, b"value=42",
                    )
                    broker.events.acknowledge.assert_called_once_with(message, address)
        broker.flows = {publisher: {}}
        broker.events.reset_mock()
        broker._on_event(message, address)
        broker.events.send.assert_not_called()
        broker.events.acknowledge.assert_not_called()

    def test_control_bytes_follow_the_agreed_layout(self):
        subscribe = ControlMessage(Operation.SUBSCRIBE, Function.REQUEST, Role.SUBSCRIBER, "north/*", qos=2)
        expected = b"\x83\x00\x07north/*"
        self.assertEqual(encode_control(subscribe), expected)
        self.assertEqual(decode_control(expected), (subscribe, len(expected)))
        denial = ControlMessage(Operation.CLOSE, Function.NEGATION, Role.BROKER, reason=0)
        self.assertEqual(encode_control(denial), b"\x34\x00")
        self.assertEqual(decode_control(b"\x34\x00"), (denial, 2))

    def test_partial_and_coalesced_control_messages(self):
        opening = ControlMessage(Operation.OPEN, Function.SUCCESS, Role.BROKER, "broker1", 54321)
        encoded = encode_control(opening)
        for length in range(len(encoded)):
            self.assertIsNone(decode_control(encoded[:length]))
        closing = ControlMessage(Operation.CLOSE, Function.REQUEST, Role.SUBSCRIBER)
        combined = encoded + encode_control(closing)
        first, size = decode_control(combined)
        self.assertEqual(first, opening)
        self.assertEqual(decode_control(combined[size:]), (closing, 1))

    def test_reserved_control_fields_are_rejected(self):
        for header in (0x18, 0x06):
            with self.assertRaises(ProtocolError):
                decode_control(bytes([header]))

    def test_control_qos_flag_does_not_add_a_payload_byte(self):
        for operation in (Operation.REGISTER, Operation.SUBSCRIBE, Operation.ANNOUNCE):
            for qos in (1, 2):
                with self.subTest(operation=operation, qos=qos):
                    message = ControlMessage(operation, Function.REQUEST, Role.BROKER, "north/*", qos=qos)
                    data = encode_control(message)
                    self.assertEqual(data[0] & 1, qos - 1)
                    self.assertEqual(len(data), 10)
                    self.assertEqual(decode_control(data), (message, len(data)))
                    for length in range(len(data)):
                        self.assertIsNone(decode_control(data[:length]))
        with self.assertRaises(ProtocolError):
            encode_control(ControlMessage(Operation.SUBSCRIBE, Function.REQUEST, Role.SUBSCRIBER, "north/*", qos=3))

    def test_control_messages_without_qos_ignore_the_flag(self):
        for operation in Operation:
            for function in Function:
                if function == Function.REQUEST and operation in (
                    Operation.REGISTER, Operation.SUBSCRIBE, Operation.ANNOUNCE,
                ):
                    continue
                with self.subTest(operation=operation, function=function):
                    message = ControlMessage(operation, function, Role.BROKER, "north/*", 43210, qos=2)
                    data = encode_control(message)
                    self.assertEqual(data[0] & 1, 0)
                    self.assertEqual(decode_control(bytes([data[0] | 1]) + data[1:]), decode_control(data))

    def test_control_utf8_byte_lengths_and_back_to_back_requests(self):
        messages = [
            ControlMessage(operation, Function.REQUEST, Role.SUBSCRIBER, "região/*", qos=qos)
            for operation, qos in ((Operation.SUBSCRIBE, 2), (Operation.UNSUBSCRIBE, 1))
        ]
        buffer = b"".join(encode_control(message) for message in messages)
        for expected in messages:
            self.assertEqual(int.from_bytes(buffer[1:3], "big"), len("região/*".encode("utf-8")))
            message, consumed = decode_control(buffer)
            self.assertEqual(message, expected)
            buffer = buffer[consumed:]
        self.assertEqual(buffer, b"")
        with self.assertRaises(ProtocolError):
            decode_control(b"\x82\x00\x01\xff")

    def test_topic_matching_uses_complete_prefix_levels(self):
        self.assertTrue(valid_topic("north/station7/temperature"))
        self.assertTrue(valid_filter("north/*"))
        self.assertFalse(valid_topic("north/*"))
        self.assertFalse(valid_filter("north/*/temperature"))
        self.assertTrue(matches_filter("north/station7/*", "north/station7/temperature"))
        self.assertFalse(matches_filter("north/*", "northern/station7/temperature"))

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
        self.assertEqual(encode_event(EventMessage(EventKind.ACK, 17)), b"\x80\x00\x00\x00\x11")

    def test_eventcast_control_byte_and_utf8_byte_lengths(self):
        for kind, qos, header in (
            (EventKind.PUBLISH, 1, 0x00), (EventKind.PUBLISH, 2, 0x00),
            (EventKind.DELIVER, 1, 0x40), (EventKind.DELIVER, 2, 0x60),
            (EventKind.FORWARD, 1, 0xC0), (EventKind.FORWARD, 2, 0xE0),
        ):
            with self.subTest(kind=kind, qos=qos):
                message = EventMessage(kind, 1, 2, qos, "região/estação/temperatura", b"\x00\xff")
                data = encode_event(message)
                self.assertEqual(data[0], header)
                self.assertEqual(int.from_bytes(data[9:11], "big"), len(message.topic.encode("utf-8")))
                self.assertEqual(int.from_bytes(data[11:13], "big"), 2)
                expected = replace(message, qos=1) if kind == EventKind.PUBLISH else message
                self.assertEqual(decode_event(data), expected)
                if kind == EventKind.PUBLISH:
                    self.assertEqual(decode_event(bytes([data[0] | 0x20]) + data[1:]), expected)
                for length in range(len(data)):
                    with self.assertRaises(ProtocolError):
                        decode_event(data[:length])
        ack = EventMessage(EventKind.ACK, 17)
        self.assertEqual(decode_event(b"\xa0\x00\x00\x00\x11"), ack)
        self.assertEqual(encode_event(EventMessage(EventKind.ACK, 17, qos=2))[0], 0x80)

    def test_eventcast_rejects_reserved_fields_and_invalid_identifiers(self):
        data = encode_event(EventMessage(EventKind.PUBLISH, 1, 2, 1, "north/station7/temperature", b"value=1"))
        for mask in (1, 2, 4, 8, 16):
            with self.subTest(mask=mask), self.assertRaises(ProtocolError):
                decode_event(bytes([mask]) + data[1:])
        for transmission_id, message_id in ((0, 1), (1, 0), (2 ** 32, 1), (1, 2 ** 32)):
            with self.subTest(transmission_id=transmission_id, message_id=message_id), self.assertRaises(ProtocolError):
                encode_event(EventMessage(EventKind.PUBLISH, transmission_id, message_id, 1, "north/station7/temperature"))
        for invalid in (
            data[:1] + bytes(4) + data[5:], data[:5] + bytes(4) + data[9:],
            b"\x80\x00\x00\x00\x00", b"\x80\x00\x00\x00\x01\x00",
            data[:13] + b"\xff" + data[14:],
        ):
            with self.subTest(invalid=invalid), self.assertRaises(ProtocolError):
                decode_event(invalid)

    def test_eventcast_accepts_32_bit_limits_and_checks_udp_size(self):
        maximum = 2 ** 32 - 1
        topic = "north/station7/temperature"
        payload = b"x" * (65507 - 13 - len(topic))
        message = EventMessage(EventKind.FORWARD, maximum, maximum, 2, topic, payload)
        self.assertEqual(decode_event(encode_event(message)), message)
        with self.assertRaises(ProtocolError):
            encode_event(EventMessage(EventKind.PUBLISH, 1, 1, 1, topic, payload + b"x"))

    def test_configuration_preserves_repeated_entries_and_named_options(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "subscriber.conf"
            path.write_text(
                f"broker_control = 127.0.0.1:43210\nlog = {directory}/sub.log\n"
                "duration = 2\nsubscribe = north/* qos=1 # comment\n"
                "subscribe = north/station7/* qos=2\n"
                "at = 0.5 unsubscribe=north/*\nat = 1 subscribe=south/* qos=2\n",
                encoding="utf-8",
            )
            config = read_config(path, Role.SUBSCRIBER)
            self.assertEqual(config.broker_control, ("127.0.0.1", 43210))
            self.assertEqual(len(config.subscribe), 2)
            self.assertEqual(config.actions[0].operation, Operation.UNSUBSCRIBE)
            self.assertEqual(config.actions[1].qos, 2)
            path.write_text("duration=2\n", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "Missing configuration keys"):
                read_config(path, Role.SUBSCRIBER)

    def test_logger_uses_unix_milliseconds_and_flushes_each_line(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "pub.log"
            logger = Logger(path, "pub1")
            before = time.time_ns() // 1_000_000
            try:
                logger.write("north/station7/temperature", 7)
                fields = path.read_text().split()
                self.assertEqual(fields[1:], ["pub1", "north/station7/temperature", "7"])
                self.assertGreaterEqual(int(fields[0]), before)
                self.assertLessEqual(int(fields[0]), time.time_ns() // 1_000_000)
            finally:
                logger.close()


class SessionTests(unittest.TestCase):
    def test_connection_allows_a_handshake_longer_than_the_poll_interval(self):
        connection = Mock()
        timeout = [None]
        connection.settimeout.side_effect = lambda value: timeout.__setitem__(0, value)

        def delayed_handshake(address):
            if timeout[0] < 0.15:
                time.sleep(timeout[0])
                raise TimeoutError("Handshake requires 150 ms")
            time.sleep(0.15)

        connection.connect.side_effect = delayed_handshake
        runtime = Runtime(threading.Event())
        with patch("src.common.SubControl.CONNECT_TIMEOUT", 0.4), patch("src.common.SubControl.socket.socket", return_value=connection), patch.object(SubControl, "start"), patch.object(SubControl, "request"):
            control = connect("pub1", Role.PUBLISHER, 12345, ("127.0.0.1", 7310), runtime)
        connection.connect.assert_called_once()
        self.assertGreater(connection.settimeout.call_args_list[0].args[0], 0.15)
        self.assertEqual(connection.settimeout.call_args_list[-1].args[0], 0.1)
        control.abort()

    def test_drain_stops_at_its_deadline_without_an_ack(self):
        events = EventCast()
        try:
            events.send(EventKind.PUBLISH, ("127.0.0.1", 40001), "north/station7/temperature", 1, 1, b"value=1")
            before = time.monotonic()
            events.drain(0.02)
            self.assertLess(time.monotonic() - before, 0.5)
            self.assertIn(1, events.pending)
        finally:
            events.close()

    def test_simultaneous_close_does_not_deadlock(self):
        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        client_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        client_socket.connect(listener.getsockname())
        server_socket, _ = listener.accept()
        listener.close()

        def accept(control, message):
            return control.response(message)

        client = SubControl(client_socket, "sub1", Role.SUBSCRIBER, 40001)
        server = SubControl(server_socket, "broker1", Role.BROKER, 40002, accept)
        client.start()
        server.start()
        try:
            client.request(Operation.OPEN, "sub1", 40001)
            self.assertEqual(client.remote_udp, ("127.0.0.1", 40002))
            self.assertEqual(server.remote_udp, ("127.0.0.1", 40001))
            self.assertFalse(client.thread.daemon)
            self.assertFalse(server.thread.daemon)
            barrier = threading.Barrier(2)

            def synchronize_close(original_send):
                def send(message):
                    if message.operation == Operation.CLOSE and message.function == Function.REQUEST:
                        barrier.wait(timeout=2)
                    original_send(message)
                return send

            client.send = synchronize_close(client.send)
            server.send = synchronize_close(server.send)
            with ThreadPoolExecutor(max_workers=2) as workers:
                results = [
                    workers.submit(control.request, Operation.CLOSE)
                    for control in (client, server)
                ]
                for result in results:
                    result.result(timeout=3)
            self.assertEqual(client.state, SessionState.CLOSED)
            self.assertEqual(server.state, SessionState.CLOSED)
            self.assertTrue(client.closed.wait(1))
            self.assertTrue(server.closed.wait(1))
            client.thread.join(timeout=1)
            server.thread.join(timeout=1)
            self.assertEqual(client.socket.fileno(), -1)
            self.assertEqual(server.socket.fileno(), -1)
        finally:
            client.close()
            server.close()
        self.assertFalse(client.thread.is_alive())
        self.assertFalse(server.thread.is_alive())

    def test_concurrent_udp_senders_get_distinct_transmission_ids(self):
        events = EventCast()
        sink = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sink.bind(("127.0.0.1", 0))
        try:
            def publish(worker):
                for index in range(50):
                    events.send(
                        EventKind.PUBLISH, sink.getsockname(), "north/station7/temperature",
                        worker * 50 + index + 1, 1, b"value=1",
                    )

            with ThreadPoolExecutor(max_workers=4) as workers:
                list(workers.map(publish, range(4)))
            self.assertEqual(set(events.pending), set(range(1, 201)))
            self.assertEqual(len({entry.message.message_id for entry in events.pending.values()}), 200)
        finally:
            events.close()
            sink.close()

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
            with sender.lock:
                self.assertEqual(sender.pending, {})
            self.assertFalse(sender.thread.daemon)
            self.assertFalse(receiver.thread.daemon)
        finally:
            sender.close()
            receiver.close()
        self.assertFalse(sender.thread.is_alive())
        self.assertFalse(receiver.thread.is_alive())

    def test_logger_serializes_lines_from_multiple_threads(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "pub.log"
            logger = Logger(path, "pub1")
            try:
                def write(worker):
                    for index in range(50):
                        logger.write("north/station7/temperature", worker * 50 + index + 1)

                with ThreadPoolExecutor(max_workers=4) as workers:
                    list(workers.map(write, range(4)))
                rows = [line.split() for line in path.read_text().splitlines()]
                self.assertEqual(len(rows), 200)
                self.assertTrue(all(len(row) == 4 for row in rows))
                self.assertEqual({int(row[3]) for row in rows}, set(range(1, 201)))
            finally:
                logger.close()

    def test_udp_shutdown_finishes_the_callback_before_closing_the_socket(self):
        sender = EventCast()
        receiver = EventCast()
        entered = threading.Event()
        release = threading.Event()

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
                self.assertTrue(receiver.closed.wait(1))
                release.set()
                closing.result(timeout=2)
            sender.drain(1)
            self.assertTrue(sender.drained.is_set())
            receiver.runtime.raise_failure()
        finally:
            release.set()
            receiver.close()
            sender.close()


class CoreTopologyTests(unittest.TestCase):
    def test_topology_matches_the_assignment_addresses_and_links(self):
        path = Path(__file__).resolve().parents[1] / "core/topology.xml"
        root = ET.parse(path).getroot()
        nodes = {node.get("id"): node for section in ("devices", "networks") for node in root.find(section)}
        self.assertEqual(len(nodes), 21)
        routers = [node for node in nodes.values() if node.get("type") == "router"]
        switches = [node for node in nodes.values() if node.get("type") == "SWITCH"]
        self.assertEqual(len(routers), 4)
        self.assertEqual(len(switches), 5)
        addresses = {}
        pairs = set()
        for edge in root.find("links"):
            left, right = edge.get("node1"), edge.get("node2")
            pairs.add(frozenset((nodes[left].get("name"), nodes[right].get("name"))))
            for side, node_id in (("iface1", left), ("iface2", right)):
                iface = edge.find(side)
                if iface is not None:
                    self.assertEqual(iface.get("ip4_mask"), "24")
                    addresses.setdefault(nodes[node_id].get("name"), set()).add(iface.get("ip4"))
        self.assertEqual(len(pairs), 21)
        for number in range(1, 4):
            self.assertEqual(addresses[f"pub{number}"], {f"10.0.1.{number + 9}"})
            self.assertEqual(addresses[f"broker{number}"], {f"10.0.{number + 2}.20"})
        for number in range(1, 7):
            self.assertEqual(addresses[f"sub{number}"], {f"10.0.2.{number + 30}"})
        for number, (left, right) in enumerate((("r1", "r2"), ("r2", "r3"), ("r3", "r4"), ("r4", "r1")), 11):
            self.assertIn(frozenset((left, right)), pairs)
            self.assertIn(f"10.0.{number}.1", addresses[left])
            self.assertIn(f"10.0.{number}.2", addresses[right])
