"""Binary EventCast datagrams and reusable, validated data templates."""

from dataclasses import dataclass, replace
from enum import IntEnum

from ..errors import ProtocolError
from ...common.topics import valid_topic


DATA_HEADER_SIZE = 13
ACK_HEADER_SIZE = 9
MAX_DATAGRAM_SIZE = 65_507


class EventKind(IntEnum):
    PUBLISH = 0
    DELIVER = 1
    ACK = 2
    FORWARD = 3


@dataclass(frozen=True, slots=True)
class EventMessage:
    """Keep publication identity end-to-end and transmission identity local to a peer."""
    kind: EventKind
    transmission_id: int
    publication_id: int = 0
    qos: int = 1
    topic: str = ""
    payload: bytes = b""
    ack_mask: int = 0


def encode_event(message: EventMessage) -> bytes:
    """Encode exactly one UDP datagram, validating all data fields before queueing."""
    try:
        kind = EventKind(message.kind)
    except ValueError as exc:
        raise ProtocolError("Unknown EventCast kind") from exc
    if not (0 if kind == EventKind.ACK else 1) <= message.transmission_id < 2 ** 32:
        raise ProtocolError("Invalid 32-bit transmission ID")
    header = int(kind) << 6
    transmission = message.transmission_id.to_bytes(4, "big")
    if kind == EventKind.ACK:
        if not 0 <= message.ack_mask < 2 ** 32:
            raise ProtocolError("Invalid 32-bit ACK mask")
        return bytes([header]) + transmission + message.ack_mask.to_bytes(4, "big")
    topic = message.topic.encode("utf-8")
    if message.qos not in (1, 2) or not valid_topic(message.topic):
        raise ProtocolError("Invalid EventCast topic or QoS")
    if not 1 <= message.publication_id < 2 ** 32:
        raise ProtocolError("Publication ID must be a nonzero 32-bit integer")
    if len(topic) > 65535 or len(message.payload) > 65535:
        raise ProtocolError("EventCast field exceeds its length limit")
    header |= (message.qos - 1) << 5
    data = b"".join((
        bytes([header]), transmission, message.publication_id.to_bytes(4, "big"),
        len(topic).to_bytes(2, "big"), len(message.payload).to_bytes(2, "big"), topic, message.payload,
    ))
    if len(data) > MAX_DATAGRAM_SIZE:
        raise ProtocolError("EventCast message exceeds the IPv4 UDP payload limit")
    return data


def decode_event(data: bytes) -> EventMessage:
    """Reject truncated, oversized or reserved-field datagrams without partial parsing."""
    if not data:
        raise ProtocolError("Empty EventCast datagram")
    if len(data) > MAX_DATAGRAM_SIZE:
        raise ProtocolError("EventCast message exceeds the IPv4 UDP payload limit")
    if data[0] & 0x1F:
        raise ProtocolError("Reserved EventCast bits must be zero")
    try:
        kind = EventKind(data[0] >> 6)
    except ValueError as exc:
        raise ProtocolError("Unknown EventCast kind") from exc
    if kind == EventKind.ACK:
        if len(data) != ACK_HEADER_SIZE:
            raise ProtocolError("Invalid EventCast ACK length")
        return EventMessage(kind, int.from_bytes(data[1:5], "big"), ack_mask=int.from_bytes(data[5:9], "big"))
    if len(data) < DATA_HEADER_SIZE:
        raise ProtocolError("Truncated EventCast header")
    # PUBLISH carries the advertised QoS; the broker still trusts the registered flow.
    qos = 1 + ((data[0] >> 5) & 1)
    transmission_id = int.from_bytes(data[1:5], "big")
    publication_id = int.from_bytes(data[5:9], "big")
    topic_length = int.from_bytes(data[9:11], "big")
    payload_length = int.from_bytes(data[11:13], "big")
    if len(data) != DATA_HEADER_SIZE + topic_length + payload_length:
        raise ProtocolError("EventCast lengths do not match the datagram")
    try:
        topic = data[13:13 + topic_length].decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ProtocolError("Invalid EventCast topic encoding") from exc
    if qos not in (1, 2) or not valid_topic(topic) or not transmission_id or not publication_id:
        raise ProtocolError("Invalid EventCast fields")
    return EventMessage(kind, transmission_id, publication_id, qos, topic, data[13 + topic_length:])


@dataclass(frozen=True, slots=True)
class PreparedEvent:
    """Share validated bytes across recipients; assign sequences only on first send."""

    message: EventMessage
    data: bytes

    def assign_sequence(self, sequence: int) -> tuple[EventMessage, bytes]:
        if not 1 <= sequence < 2 ** 32:
            raise ProtocolError("EventCast transmission ID exhausted")
        message = replace(self.message, transmission_id=sequence)
        data = self.data[:1] + sequence.to_bytes(4, "big") + self.data[5:]
        return message, data


def prepare_event(kind: EventKind, topic: str, publication_id: int, qos: int, payload: bytes) -> PreparedEvent:
    """Validate and encode a data message once, before it enters any send queue."""
    if kind == EventKind.ACK:
        raise ProtocolError("Use acknowledge() to send an ACK")
    message = EventMessage(kind, 1, publication_id, qos, topic, payload)
    data = encode_event(message)
    return PreparedEvent(replace(message, transmission_id=0), data)
