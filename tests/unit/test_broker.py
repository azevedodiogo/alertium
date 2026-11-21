import threading
import unittest
from unittest.mock import Mock

from src.common.topics import SubscriptionIndex
from src.nodes.broker import Broker
from src.protocols.eventcast.messages import EventKind, EventMessage, decode_event, encode_event
from src.protocols.subcontrol.session import SessionState


# Verifica as decisões de encaminhamento do broker sem rede real.
class BrokerTests(unittest.TestCase):
    # Verifica que o broker usa o QoS registado para encaminhar a publicação.
    def test_broker_uses_registered_qos_instead_of_the_publish_flag(self):
        broker = object.__new__(Broker)
        broker._lock = threading.RLock()
        broker._events = Mock()
        broker._peering = Mock(neighbors=())
        publisher = Mock(state=SessionState.OPEN)
        subscriber = Mock(state=SessionState.OPEN, remote_udp=("127.0.0.1", 40002))
        address = ("127.0.0.1", 40001)
        topic = "north/station7/temperature"
        broker._sessions_by_endpoint = {address: publisher}
        broker._subscriptions = SubscriptionIndex()
        broker._subscriptions.subscribe(subscriber, "north/*", 1)
        broker._subscriptions.subscribe(subscriber, "north/station7/*", 2)
        for registered_qos in (1, 2):
            for wire_flag in (0, 1):
                with self.subTest(registered_qos=registered_qos, wire_flag=wire_flag):
                    broker._registrations = {publisher: {topic: registered_qos}}
                    broker._events.reset_mock()
                    data = encode_event(EventMessage(EventKind.PUBLISH, 17, 42, 1, topic, b"value=42"))
                    message = decode_event(bytes([wire_flag << 5]) + data[1:])
                    broker._on_event(message, address)
                    broker._events.send_many.assert_called_once_with(EventKind.DELIVER, [(subscriber.remote_udp, registered_qos)], topic, 42, b"value=42")
                    broker._events.acknowledge.assert_called_once_with(message, address)
        broker._registrations = {publisher: {}}
        broker._events.reset_mock()
        broker._on_event(message, address)
        broker._events.send_many.assert_not_called()
        broker._events.acknowledge.assert_not_called()
