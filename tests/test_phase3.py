from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import socket
import subprocess
import tempfile
import threading
import time
import unittest
from unittest.mock import Mock, patch

from src.Broker import Broker
from src.Publisher import Publisher
from src.Subscriber import Subscriber
from src.common.Config import BrokerConfig, PublishFlow, PublisherConfig, SubscriberConfig, Subscription, TimedAction, read_config
from src.common.EventCast import EventCast, EventKind, EventMessage, WINDOW_SIZE, decode_event
from src.common.Logger import Logger
from src.common.Messages import Operation, Role
from src.common.SubControl import SubControl
from src.common.Runtime import Runtime
from tools.Validation import validate_logs
from tests.test_phase1 import ProcessHarness, free_port
from tests.test_phase2 import wait_for


ROOT = Path(__file__).resolve().parents[1]
TEMPERATURE = "north/station7/temperature"
HUMIDITY = "north/station7/humidity"
OTHER_TEMPERATURE = "north/station8/temperature"
ALERT = "south/station3/ignition"


class DeliveryTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="tp2-g2-")
        self.path = Path(self.temporary.name) / "sub.log"
        config = SubscriberConfig(("127.0.0.1", 7310), self.path, 30, (Subscription("north/*", 2),), ())
        self.subscriber = Subscriber("sub1", config, Runtime(threading.Event()))
        self.subscriber.filters = {"north/*": 2}
        self.logger = Logger(self.path, "sub1")

    def tearDown(self):
        self.logger.close()
        self.temporary.cleanup()

    def test_concurrent_g2_repetitions_are_recorded_once(self):
        def deliver(transmission_id):
            return self.subscriber._record_delivery(EventMessage(EventKind.DELIVER, transmission_id, 42, 2, TEMPERATURE, b"value=42"), self.logger)

        with ThreadPoolExecutor(max_workers=8) as workers:
            recorded = list(workers.map(deliver, range(1, 101)))
        self.assertEqual(sum(recorded), 1)
        self.assertEqual(len(self.path.read_text().splitlines()), 1)
        self.assertEqual(self.subscriber.delivered, {(TEMPERATURE, 42)})

    def test_same_number_in_different_topics_is_recorded_twice(self):
        for topic in (TEMPERATURE, OTHER_TEMPERATURE):
            self.subscriber._record_delivery(EventMessage(EventKind.DELIVER, 1, 42, 2, topic), self.logger)
        self.assertEqual(len(self.path.read_text().splitlines()), 2)
        self.assertEqual(self.subscriber.delivered, {(TEMPERATURE, 42), (OTHER_TEMPERATURE, 42)})

    def test_g1_records_every_repetition_without_tracking_duplicates(self):
        for transmission_id in range(1, 51):
            self.assertTrue(self.subscriber._record_delivery(EventMessage(EventKind.DELIVER, transmission_id, 42, 1, TEMPERATURE), self.logger))
        self.assertEqual(len(self.path.read_text().splitlines()), 50)
        self.assertEqual(self.subscriber.delivered, set())

    def test_failed_log_write_does_not_mark_the_publication_as_delivered(self):
        message = EventMessage(EventKind.DELIVER, 1, 42, 2, TEMPERATURE)
        failed_logger = Mock()
        failed_logger.write.side_effect = OSError("Simulated write failure")
        with self.assertRaises(OSError):
            self.subscriber._record_delivery(message, failed_logger)
        self.assertNotIn((TEMPERATURE, 42), self.subscriber.delivered)
        self.assertTrue(self.subscriber._record_delivery(message, self.logger))
        self.assertEqual(len(self.path.read_text().splitlines()), 1)

    def test_g2_history_does_not_include_a_previous_g1_delivery(self):
        self.assertTrue(self.subscriber._record_delivery(EventMessage(EventKind.DELIVER, 1, 42, 1, TEMPERATURE), self.logger))
        self.assertEqual(self.subscriber.delivered, set())
        self.assertTrue(self.subscriber._record_delivery(EventMessage(EventKind.DELIVER, 2, 42, 2, TEMPERATURE), self.logger))
        self.assertFalse(self.subscriber._record_delivery(EventMessage(EventKind.DELIVER, 3, 42, 2, TEMPERATURE), self.logger))
        self.assertEqual(len(self.path.read_text().splitlines()), 2)
        self.assertEqual(self.subscriber.delivered, {(TEMPERATURE, 42)})


class ApplicationHarness(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="tp2-phase3-")
        self.directory = Path(self.temporary.name)
        self.control_port = free_port(socket.SOCK_STREAM)
        self.data_port = free_port(socket.SOCK_DGRAM)
        self.applications = []
        self.publisher_configs = {}
        self.subscriber_configs = {}

    def tearDown(self):
        for _, runtime, _ in self.applications:
            runtime.stop.set()
        for _, runtime, thread in self.applications:
            thread.join(timeout=4)
            self.assertFalse(thread.is_alive())
            runtime.join_threads()
            runtime.raise_failure()
        self.temporary.cleanup()

    def launch(self, application_class, identifier, config):
        runtime = Runtime(threading.Event())
        application = application_class(identifier, config, runtime)
        thread = runtime.start_thread(f"test-{identifier}", lambda: application.run(time.monotonic()))
        self.applications.append((application, runtime, thread))
        return application, runtime, thread

    def broker(self, evict_after=5):
        return self.launch(Broker, "broker1", BrokerConfig("127.0.0.1", self.control_port, self.data_port, 30, evict_after, ()))[0]

    def subscriber(self, identifier, subscriptions):
        config = SubscriberConfig(("127.0.0.1", self.control_port), self.directory / f"{identifier}.log", 30, tuple(subscriptions), ())
        self.subscriber_configs[identifier] = config
        return self.launch(Subscriber, identifier, config)[0]

    def publisher(self, identifier, flows):
        config = PublisherConfig(("127.0.0.1", self.control_port), self.directory / f"{identifier}.log", 0.1, 6, tuple(flows))
        self.publisher_configs[identifier] = config
        return self.launch(Publisher, identifier, config)

    def rows(self, identifier):
        path = self.directory / f"{identifier}.log"
        return [line.split() for line in path.read_text().splitlines()] if path.exists() else []


class SubscriptionRulesTests(ApplicationHarness):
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

        def request(control, operation, *args, **kwargs):
            response = original_request(control, operation, *args, **kwargs)
            if control.role == Role.SUBSCRIBER and operation in (Operation.SUBSCRIBE, Operation.UNSUBSCRIBE):
                with subscriber.lock, broker.lock:
                    session = broker.identities["sub1"]
                    snapshots.append((subscriber.filters.get(topic_filter), broker.subscriptions[session].get(topic_filter)))
                if len(snapshots) == 5:
                    completed.set()
            return response

        with patch.object(SubControl, "request", request):
            thread = runtime.start_thread("test-sub1", lambda: subscriber.run(time.monotonic()))
            self.applications.append((subscriber, runtime, thread))
            self.assertTrue(completed.wait(3))
        self.assertEqual(snapshots, [(2, 2), (2, 2), (None, None), (1, 1), (2, 2)])


class FanoutTests(ApplicationHarness):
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

        def all_subscribed():
            with broker.lock:
                return len(broker.subscriptions) == 6 and all(broker.subscriptions.values())

        self.assertTrue(wait_for(all_subscribed))
        subscriber_ports = {subscriber.control.udp_port: identifier for identifier, subscriber in subscribers.items()}
        trace = []
        dropped = set()
        lock = threading.Lock()
        original_send = EventCast._send_datagram
        original_acknowledge = EventCast.acknowledge
        accepted = Counter()

        def acknowledge_after_processing(events, message, address):
            if events.port == self.data_port:
                accepted[message.topic, message.message_id] += 1
            else:
                identifier = subscriber_ports[events.port]
                if message.qos == 2:
                    self.assertIn((message.topic, message.message_id), subscribers[identifier].delivered)
                    self.assertIn((message.topic, str(message.message_id)), {tuple(row[2:]) for row in self.rows(identifier)})
            original_acknowledge(events, message, address)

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

            def deliveries_drained():
                with broker.events.lock:
                    return not broker.events.pending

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
                unique_deliveries[target, message.transmission_id] = (identifier, message.topic, message.message_id)
            if message.kind != EventKind.ACK:
                versions.setdefault((port, target, message.transmission_id), set()).add(data)
        self.assertTrue(all(len(data) == 1 for data in versions.values()))
        # Repeated PUBLISH packets are accepted again in G1. Each acceptance still
        # creates one delivery per matching subscriber, never one per filter.
        counted_deliveries = Counter(unique_deliveries.values())
        for identifier, topics in expected_qos.items():
            for (topic, message_id), count in accepted.items():
                self.assertEqual(counted_deliveries[identifier, topic, message_id], count if topic in topics else 0)

    def test_stalled_subscriber_does_not_delay_healthy_g2_subscriber(self):
        broker = self.broker(evict_after=1.5)
        healthy = self.subscriber("healthy", (Subscription("north/*", 2),))
        stalled = self.subscriber("stalled", (Subscription("north/*", 2),))

        def subscribed():
            with broker.lock:
                return len(broker.subscriptions) == 2 and all(broker.subscriptions.values())

        self.assertTrue(wait_for(subscribed))
        stalled_address = ("127.0.0.1", stalled.control.udp_port)
        original_send = EventCast._send_datagram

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
            with broker.events.lock:
                outbox = broker.events.outboxes[stalled_address]
                self.assertEqual(len(outbox.inflight), WINDOW_SIZE)
                self.assertGreater(len(outbox.queued), 0)
            with broker.lock:
                self.assertIn("stalled", broker.identities)

            def expelled():
                with broker.lock:
                    return "stalled" not in broker.identities

            self.assertTrue(wait_for(expelled, 2.5))
            self.assertEqual(len(self.rows("stalled")), WINDOW_SIZE)
            _, runtime, thread = self.publisher("pub2", (PublishFlow(OTHER_TEMPERATURE, 2, 3, 30),))
            thread.join(timeout=2)
            runtime.raise_failure()
            self.assertFalse(thread.is_alive())
            self.assertTrue(wait_for(lambda: len(self.rows("healthy")) == 99))
        result = validate_logs(self.publisher_configs, {"healthy": self.subscriber_configs["healthy"]})
        self.assertTrue(result.passed, result)
        self.assertEqual(healthy.delivered, {(row[2], int(row[3])) for row in self.rows("healthy")})


class TerminalTests(ProcessHarness):
    def test_separate_validator_checks_real_fanout_logs_after_shutdown(self):
        config = self.directory / "broker1.conf"
        config.write_text(f"bind=127.0.0.1\ncontrol_port={self.control_port}\ndata_port={self.data_port}\nduration=2.8\nevict_after=5\n", encoding="utf-8")
        # Start the clients first; the control connection retries while the broker starts.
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


class CoreSamplesTests(unittest.TestCase):
    def test_phase3_configurations_cover_mixed_qos_overlap_and_no_interest(self):
        directory = ROOT / "core/phase3"
        publishers = {f"pub{number}": read_config(directory / f"publisher{number}.conf", Role.PUBLISHER) for number in range(1, 4)}
        subscribers = {f"sub{number}": read_config(directory / f"subscriber{number}.conf", Role.SUBSCRIBER) for number in range(1, 7)}
        broker = read_config(directory / "broker.conf", Role.BROKER)
        self.assertEqual(broker.bind, "10.0.3.20")
        self.assertEqual(broker.peers, ())
        self.assertEqual(sum(flow.count for config in publishers.values() for flow in config.publish), 520)
        self.assertEqual(len({flow.topic for config in publishers.values() for flow in config.publish}), 4)
        self.assertEqual({flow.qos for config in publishers.values() for flow in config.publish}, {1, 2})
        self.assertEqual(len(subscribers["sub1"].subscribe), 2)
        self.assertEqual(subscribers["sub2"].subscribe, (Subscription(TEMPERATURE, 1),))
        self.assertEqual(subscribers["sub3"].subscribe, (Subscription(TEMPERATURE, 2),))
        self.assertEqual(subscribers["sub6"].subscribe, (Subscription("east/*", 2),))
        self.assertTrue(all(not config.actions for config in subscribers.values()))
