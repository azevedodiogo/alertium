# Datagramas binários do EventCast e modelos de dados reutilizáveis.

from dataclasses import dataclass, replace
from enum import IntEnum

from ..errors import ProtocolError
from ...common.topic_ids import TopicIds, pack_ids, unpack_ids
from ...common.topics import valid_topic


DATA_HEADER_SIZE = 13
ACK_HEADER_SIZE = 9
FORWARD_IDS_FLAG = 0x10
FORWARD_IDS_HEADER_SIZE = 17
MAX_DATAGRAM_SIZE = 65_507


# Enumera os tipos de mensagem codificados no byte de controlo.
class EventKind(IntEnum):
    PUBLISH = 0
    DELIVER = 1
    ACK = 2
    FORWARD = 3


# Representa dados ou ACKs com os seus identificadores de salto e publicação.
@dataclass(frozen=True, slots=True)
class EventMessage:
    kind: EventKind
    transmission_id: int
    publication_id: int = 0
    qos: int = 1
    topic: str = ""
    payload: bytes = b""
    ack_mask: int = 0
    topic_ids: TopicIds = ()


# Codifica um datagrama UDP validado no formato binário.
def encode_event(message: EventMessage) -> bytes:
    try:
        kind = EventKind(message.kind)
    except ValueError as exc:
        raise ProtocolError("Unknown EventCast kind") from exc
    if not (0 if kind == EventKind.ACK else 1) <= message.transmission_id < 2 ** 32:
        raise ProtocolError("Invalid 32-bit transmission ID")
    header = int(kind) << 6
    transmission = message.transmission_id.to_bytes(4, "big")
    if kind == EventKind.ACK:
        if message.topic_ids or not 0 <= message.ack_mask < 2 ** 32:
            raise ProtocolError("Invalid 32-bit ACK mask")
        return bytes([header]) + transmission + message.ack_mask.to_bytes(4, "big")
    if message.qos not in (1, 2):
        raise ProtocolError("Invalid EventCast QoS")
    if not 1 <= message.publication_id < 2 ** 32:
        raise ProtocolError("Publication ID must be a nonzero 32-bit integer")
    header |= (message.qos - 1) << 5
    if len(message.payload) > 65535:
        raise ProtocolError("EventCast content exceeds its length limit")
    content_length = len(message.payload).to_bytes(2, "big")
    if message.topic_ids:
        if kind != EventKind.FORWARD or len(message.topic_ids) != 3 or 0 in message.topic_ids:
            raise ProtocolError("Only FORWARD accepts three nonzero topic IDs")
        header |= FORWARD_IDS_FLAG
        fields = content_length + pack_ids(message.topic_ids)
    else:
        if not valid_topic(message.topic):
            raise ProtocolError("Invalid EventCast topic")
        topic = message.topic.encode("utf-8")
        if len(topic) > 65535:
            raise ProtocolError("EventCast topic exceeds its length limit")
        fields = len(topic).to_bytes(2, "big") + content_length + topic
    data = b"".join((bytes([header]), transmission, message.publication_id.to_bytes(4, "big"), fields, message.payload))
    if len(data) > MAX_DATAGRAM_SIZE:
        raise ProtocolError("EventCast message exceeds the IPv4 UDP payload limit")
    return data


# Descodifica um datagrama completo e rejeita campos ou comprimentos inválidos.
def decode_event(data: bytes) -> EventMessage:
    if not data:
        raise ProtocolError("Empty EventCast datagram")
    if len(data) > MAX_DATAGRAM_SIZE:
        raise ProtocolError("EventCast message exceeds the IPv4 UDP payload limit")
    kind = EventKind(data[0] >> 6)
    uses_ids = kind == EventKind.FORWARD and bool(data[0] & FORWARD_IDS_FLAG)
    if data[0] & (0x0F if uses_ids else 0x1F):
        raise ProtocolError("Reserved EventCast bits must be zero")
    if kind == EventKind.ACK:
        if len(data) != ACK_HEADER_SIZE:
            raise ProtocolError("Invalid EventCast ACK length")
        return EventMessage(kind, int.from_bytes(data[1:5], "big"), ack_mask=int.from_bytes(data[5:9], "big"))
    if len(data) < (FORWARD_IDS_HEADER_SIZE if uses_ids else DATA_HEADER_SIZE):
        raise ProtocolError("Truncated EventCast header")
    # O PUBLISH leva o QoS anunciado e o broker usa o QoS do registo.
    qos = 1 + ((data[0] >> 5) & 1)
    transmission_id = int.from_bytes(data[1:5], "big")
    publication_id = int.from_bytes(data[5:9], "big")
    if not transmission_id or not publication_id:
        raise ProtocolError("Invalid EventCast identifiers")
    if uses_ids:
        payload_length = int.from_bytes(data[9:11], "big")
        ids = unpack_ids(data[11:FORWARD_IDS_HEADER_SIZE])
        if 0 in ids or len(data) != FORWARD_IDS_HEADER_SIZE + payload_length:
            raise ProtocolError("Invalid compact FORWARD fields")
        return EventMessage(kind, transmission_id, publication_id, qos, payload=data[FORWARD_IDS_HEADER_SIZE:], topic_ids=ids)
    topic_length = int.from_bytes(data[9:11], "big")
    payload_length = int.from_bytes(data[11:13], "big")
    if len(data) != DATA_HEADER_SIZE + topic_length + payload_length:
        raise ProtocolError("EventCast lengths do not match the datagram")
    try:
        topic = data[13:13 + topic_length].decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ProtocolError("Invalid EventCast topic encoding") from exc
    if not valid_topic(topic):
        raise ProtocolError("Invalid EventCast fields")
    return EventMessage(kind, transmission_id, publication_id, qos, topic, data[13 + topic_length:])


# Guarda um modelo codificado antes de atribuir a sequência do destino.
@dataclass(frozen=True, slots=True)
class PreparedEvent:
    message: EventMessage
    data: bytes

    # Insere a sequência de transmissão e preserva os restantes bytes.
    def assign_sequence(self, sequence: int) -> tuple[EventMessage, bytes]:
        if not 1 <= sequence < 2 ** 32:
            raise ProtocolError("EventCast transmission ID exhausted")
        message = replace(self.message, transmission_id=sequence)
        data = self.data[:1] + sequence.to_bytes(4, "big") + self.data[5:]
        return message, data


# Valida e codifica o modelo de dados antes de o colocar na fila de envio.
def prepare_event(kind: EventKind, topic: str, publication_id: int, qos: int, payload: bytes, *,
                  topic_ids: TopicIds = ()) -> PreparedEvent:
    if kind == EventKind.ACK:
        raise ProtocolError("Use acknowledge() to send an ACK")
    message = EventMessage(kind, 1, publication_id, qos, topic, payload, topic_ids=topic_ids)
    data = encode_event(message)
    return PreparedEvent(replace(message, transmission_id=0), data)
