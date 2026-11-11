from collections import Counter
from pathlib import Path
import signal
import socket
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from src.Broker import Broker
from src.Publisher import Publisher
from src.Subscriber import Subscriber
from src.common.Config import BrokerConfig, PublishFlow, PublisherConfig, SubscriberConfig, Subscription
from src.common.EventCast import EventCast, EventKind, EventMessage, INITIAL_RTO, MAX_RTO, MIN_RTO, RtoEstimator, WINDOW_SIZE, decode_event, encode_event
from src.common.Messages import Reason, Role
from src.common.Runtime import Runtime
from src.common.SubControl import RequestRejected, connect
from tests.test_phase1 import ProcessHarness, free_port


TOPIC = "north/station7/temperature"


def wait_for(predicate, timeout=3):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return bool(predicate())


class RtoTests(unittest.TestCase):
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


class TransportTests(unittest.TestCase):
    def setUp(self):
        self.transports = []
        self.sinks = []

    def tearDown(self):
        for transport in self.transports:
            transport.close()
        for sink in self.sinks:
            sink.close()
        for transport in self.transports:
            transport.runtime.raise_failure()

    def transport(self, handler=None):
        transport = EventCast()
        self.transports.append(transport)
        transport.start(handler if handler is not None else lambda message, address: None)
        return transport

    def sink(self):
        sink = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sink.bind(("127.0.0.1", 0))
        sink.settimeout(1)
        self.sinks.append(sink)
        return sink

    def test_window_queues_excess_and_only_valid_acks_release_slots(self):
        sender = self.transport()
        sink = self.sink()
        address = sink.getsockname()
        for number in range(1, WINDOW_SIZE + 4):
            sender.send(EventKind.PUBLISH, address, TOPIC, number, 1, b"value=1")
        received = [decode_event(sink.recvfrom(65535)[0]).transmission_id for _ in range(WINDOW_SIZE)]
        self.assertEqual(received, list(range(1, WINDOW_SIZE + 1)))
        sink.settimeout(0.05)
        # An ACK for a queued, never-sent transmission must not advance the window.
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
        with sender.lock:
            self.assertEqual(len(sender.outboxes[address].inflight), WINDOW_SIZE)
            self.assertEqual(len(sender.outboxes[address].queued), 2)

    def test_retransmission_is_selective_and_preserves_both_identifiers(self):
        sender = self.transport()
        received = []
        transmitted = []
        receiver = EventCast()
        self.transports.append(receiver)
        original_send = sender._send_datagram
        dropped = False

        def send_with_loss(data, address):
            nonlocal dropped
            message = decode_event(data)
            transmitted.append(message)
            if message.message_id == 2 and not dropped:
                dropped = True
                return
            original_send(data, address)

        def receive(message, address):
            received.append(message)
            receiver.acknowledge(message, address)

        receiver.start(receive)
        with patch.object(sender, "_send_datagram", side_effect=send_with_loss):
            for number in range(1, 6):
                sender.send(EventKind.PUBLISH, ("127.0.0.1", receiver.port), TOPIC, number, 1, b"value=1")
            sender.drain(3)
        self.assertTrue(sender.drained.is_set())
        self.assertEqual(Counter(message.message_id for message in transmitted), Counter({1: 1, 2: 2, 3: 1, 4: 1, 5: 1}))
        self.assertEqual(Counter(message.message_id for message in received), Counter(range(1, 6)))
        duplicate = [message for message in transmitted if message.message_id == 2]
        self.assertEqual(duplicate[0], duplicate[1])

    def test_retransmitted_packets_do_not_supply_rtt_samples(self):
        sender = self.transport()
        sink = self.sink()
        sink.settimeout(2)
        address = sink.getsockname()
        sender.send(EventKind.PUBLISH, address, TOPIC, 1, 1, b"value=1")
        first = sink.recvfrom(65535)[0]
        retransmitted = sink.recvfrom(65535)[0]
        self.assertEqual(first, retransmitted)
        with sender.lock:
            self.assertEqual(sender.pending[1].attempts, 2)
            self.assertEqual(sender.pending[1].timeout, min(MAX_RTO, 2 * INITIAL_RTO))
        sink.sendto(encode_event(EventMessage(EventKind.ACK, 1)), ("127.0.0.1", sender.port))
        sender.drain(1)
        with sender.lock:
            self.assertIsNone(sender.outboxes[address].estimator.srtt)
        sender.send(EventKind.PUBLISH, address, TOPIC, 2, 1, b"value=2")
        sink.recvfrom(65535)
        sink.sendto(encode_event(EventMessage(EventKind.ACK, 2)), ("127.0.0.1", sender.port))
        sender.drain(1)
        with sender.lock:
            self.assertIsNotNone(sender.outboxes[address].estimator.srtt)

    def test_a_full_window_does_not_block_another_destination(self):
        sender = self.transport()
        sink = self.sink()
        receiver = EventCast()
        self.transports.append(receiver)
        receiver.start(receiver.acknowledge)
        for number in range(1, WINDOW_SIZE + 5):
            sender.send(EventKind.DELIVER, sink.getsockname(), TOPIC, number, 1, b"value=1")
        for number in range(1, 6):
            sender.send(EventKind.DELIVER, ("127.0.0.1", receiver.port), TOPIC, number, 1, b"value=1")

        def healthy_drained():
            with sender.lock:
                return all(pending.address == sink.getsockname() for pending in sender.pending.values())

        self.assertTrue(wait_for(healthy_drained))
        with sender.lock:
            self.assertEqual(len(sender.pending), WINDOW_SIZE + 4)
        sender.discard(sink.getsockname())
        self.assertTrue(sender.drained.is_set())

    def test_drain_limits_live_retries_and_close_discards_the_queue(self):
        sender = self.transport()
        sink = self.sink()
        for number in range(1, WINDOW_SIZE + 5):
            sender.send(EventKind.PUBLISH, sink.getsockname(), TOPIC, number, 1, b"value=1")
        started = time.monotonic()
        sender.drain(INITIAL_RTO + 0.2)
        elapsed = time.monotonic() - started
        self.assertGreaterEqual(elapsed, INITIAL_RTO + 0.15)
        self.assertLess(elapsed, INITIAL_RTO + 0.7)
        with sender.lock:
            self.assertEqual(len(sender.pending), WINDOW_SIZE + 4)
            self.assertEqual(sum(pending.attempts == 2 for pending in sender.pending.values()), WINDOW_SIZE)
            self.assertEqual(sum(pending.attempts == 0 for pending in sender.pending.values()), 4)
        sender.close()
        self.assertFalse(sender.sender_thread.is_alive())
        self.assertEqual(sender.pending, {})
        self.assertTrue(sender.drained.is_set())

    def test_expiry_uses_ack_progress_and_ignores_duplicate_acks(self):
        sender = self.transport()
        sink = self.sink()
        address = sink.getsockname()
        sender.send(EventKind.DELIVER, address, TOPIC, 1, 1, b"value=1")
        sender.send(EventKind.DELIVER, address, TOPIC, 2, 1, b"value=2")
        sink.recvfrom(65535)
        sink.recvfrom(65535)
        with patch("src.common.EventCast.time.monotonic", return_value=100):
            sender._acknowledged(1, address)
        with patch("src.common.EventCast.time.monotonic", return_value=100.5):
            sender._acknowledged(1, address)
            sender._acknowledged(999, address)
            self.assertFalse(sender.expire(address, 1))
        with patch("src.common.EventCast.time.monotonic", return_value=101.01):
            self.assertTrue(sender.expire(address, 1))
        self.assertTrue(sender.drained.is_set())
        self.assertFalse(sender.expire(address, 0))


    def test_new_delivery_after_idle_starts_a_fresh_eviction_deadline(self):
        sender = self.transport()
        sink = self.sink()
        address = sink.getsockname()
        sender.send(EventKind.DELIVER, address, TOPIC, 1, 1, b"value=1")
        sink.recvfrom(65535)
        with sender.lock, patch("src.common.EventCast.time.monotonic", return_value=90):
            sender._acknowledged(1, address)
            self.assertIsNone(sender.outboxes[address].last_progress)
        with sender.lock, patch("src.common.EventCast.time.monotonic", return_value=100):
            self.assertFalse(sender.expire(address, 1))
            sender.send(EventKind.DELIVER, address, TOPIC, 2, 1, b"value=2")
            self.assertEqual(sender.outboxes[address].last_progress, 100)
            self.assertFalse(sender.expire(address, 1))
        with sender.lock, patch("src.common.EventCast.time.monotonic", return_value=100.5):
            self.assertFalse(sender.expire(address, 1))


class LossIntegrationTests(unittest.TestCase):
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

            def send_with_losses(events, data, target):
                message = decode_event(data)
                key = None
                with fault_lock:
                    if message.kind == EventKind.PUBLISH and message.message_id == 2:
                        key = "publish-data"
                    elif message.kind == EventKind.DELIVER and message.message_id == 3:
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
                    self.assertTrue(wait_for(lambda: subscriber.control is not None and bool(subscriber.filters)))
                    _, publisher_runtime, publisher_thread = launch(Publisher, "pub1", PublisherConfig(address, directory / "pub.log", 0.1, 6, (PublishFlow(TOPIC, 1, 12, 100),)))
                    publisher_thread.join(timeout=7)
                    self.assertFalse(publisher_thread.is_alive())
                    publisher_runtime.raise_failure()

                    def all_deliveries_confirmed():
                        with broker.events.lock:
                            return not broker.events.pending

                    self.assertTrue(wait_for(all_deliveries_confirmed, 5))
                    published = [line.split() for line in (directory / "pub.log").read_text().splitlines()]
                    delivered = [line.split() for line in (directory / "sub.log").read_text().splitlines()]
                    self.assertEqual(len(published), 12)
                    self.assertEqual({tuple(row[2:]) for row in published}, {tuple(row[2:]) for row in delivered})
                    self.assertEqual(dropped, {"publish-data", "deliver-data", "publish-ack", "deliver-ack"})
                    # Retransmissions reuse exactly the same bytes and IDs on each hop.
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


class PauseTests(ProcessHarness):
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
            # Reusing the same ID proves that the original TCP session was removed.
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

    def test_idle_subscriber_is_not_evicted_without_pending_deliveries(self):
        self.broker(duration=1.2, evict_after=0.1)
        subscriber = self.subscriber(duration=0.9)
        self.publisher(flows="")
        time.sleep(0.5)
        self.assertIsNone(subscriber.poll())
        self.finish()
        self.assertEqual(self.rows("sub1"), [])
