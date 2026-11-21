import unittest

from src.common.topic_ids import TopicDictionary
from src.protocols.errors import ProtocolError
from src.protocols.eventcast.messages import EventKind, EventMessage, decode_event, encode_event
from src.protocols.subcontrol.messages import ControlMessage, Function, Operation, Role, decode_control, encode_control
from src.protocols.subcontrol.peer_messages import apply_update, encode_definition, encode_filter


# Verifica o formato binário e os dicionários de tópicos entre brokers.
class BrokerFrameTests(unittest.TestCase):
    # Verifica a descodificação de mensagens de broker parciais na mesma ligação TCP.
    def test_broker_open_and_control_payload_frames_can_share_one_tcp_read(self):
        messages = [
            ControlMessage(Operation.OPEN, Function.REQUEST, Role.BROKER, "broker1", 7311, listen_port=7310),
            ControlMessage(Operation.ANNOUNCE, Function.REQUEST, Role.BROKER, qos=2, peer_data=b"\x01\x00\x01\x00\x00"),
            ControlMessage(Operation.WITHDRAW, Function.REQUEST, Role.BROKER, peer_data=b"\x00norte/*"),
        ]
        stream = b"".join(encode_control(message) for message in messages)
        self.assertEqual(encode_control(messages[0]), b"\x04\x00\x07broker1\x1c\x8f\x1c\x8e")
        for message in messages:
            expected = encode_control(message)
            for size in range(len(expected)):
                self.assertIsNone(decode_control(stream[:size]))
            self.assertEqual(decode_control(stream), (message, len(expected)))
            stream = stream[len(expected):]
        self.assertEqual(stream, b"")

    # Verifica a reutilização de prefixos, wildcards e declarações incompatíveis.
    def test_wildcard_and_topic_share_prefixes_without_changing_existing_ids(self):
        dictionary = TopicDictionary()
        region = dictionary.propose("north")
        self.assertEqual(region, (1,))
        self.assertIsNone(dictionary.ids_for("north"))
        self.assertEqual(apply_update(encode_definition("north/*", region, announce=True), dictionary, withdraw=False), "north/*")
        topic = "north/station7/temperature"
        ids = dictionary.propose(topic)
        dictionary.install(topic, ids)
        self.assertEqual(ids, (1, 1, 1))
        self.assertEqual(dictionary.propose("north/station7/humidity"), (1, 1, 2))
        self.assertEqual(dictionary.propose("south/station7/humidity"), (2, 1, 1))
        for topic_filter, prefix in (("north/*", region), ("north/station7/*", ids[:2]), (topic, ids)):
            self.assertEqual(apply_update(encode_filter(topic_filter, prefix), dictionary, withdraw=True), topic_filter)
        with self.assertRaises(ProtocolError):
            dictionary.install("north/station8/invalid", ids)
        self.assertEqual(dictionary.resolve(ids), topic)
        self.assertIsNone(dictionary.ids_for("north/station8"))
        for invalid in (b"\x01\0\0\0\1", b"\x01\0\1\0\0\0\1", b"\x01\0\2\0\0"):
            with self.assertRaises(ProtocolError):
                apply_update(invalid, dictionary, withdraw=False)

    # Verifica o FORWARD compacto e a rejeição de wildcards ou dados truncados.
    def test_compact_forward_uses_six_id_bytes_and_rejects_wildcards(self):
        compact = EventMessage(EventKind.FORWARD, 17, 42, 2, payload=b"x", topic_ids=(1, 7, 3))
        data = encode_event(compact)
        self.assertEqual(data, b"\xf0\0\0\0\x11\0\0\0\x2a\0\x01\0\x01\0\x07\0\x03x")
        self.assertEqual(decode_event(data), compact)
        for invalid in (data[:16], data[:15] + b"\0\0x", bytes([data[0] & 0x3f]) + data[1:]):
            with self.assertRaises(ProtocolError):
                decode_event(invalid)
