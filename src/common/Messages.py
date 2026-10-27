from dataclasses import dataclass
from enum import IntEnum


class ProtocolError(ValueError):
    pass


class Role(IntEnum):
    PUBLISHER = 0
    SUBSCRIBER = 1
    BROKER = 2


class Operation(IntEnum):
    OPEN = 0
    CLOSE = 1
    REGISTER = 2
    UNREGISTER = 3
    SUBSCRIBE = 4
    UNSUBSCRIBE = 5
    ANNOUNCE = 6
    WITHDRAW = 7


class Function(IntEnum):
    REQUEST = 0
    SUCCESS = 1
    NEGATION = 2


class Reason(IntEnum):
    UNSPECIFIED = 0
    INVALID_STATE = 1
    INVALID_ROLE = 2
    INVALID_FIELD = 3
    DUPLICATE_ID = 4
    TOPIC_IN_USE = 5
    UNSUPPORTED = 6


@dataclass(frozen=True)
class ControlMessage:
    operation: Operation
    function: Function
    sender: Role
    text: str = ""
    udp_port: int = 0
    qos: int = 1
    reason: int = 0


def valid_identifier(value: str) -> bool:
    return bool(value) and not any(c.isspace() or c == "\0" for c in value)


def valid_topic(topic: str) -> bool:
    parts = topic.split("/")
    return len(parts) == 3 and all(
        valid_identifier(part) and "*" not in part for part in parts
    )


def valid_filter(topic_filter: str) -> bool:
    if valid_topic(topic_filter):
        return True
    parts = topic_filter.split("/")
    return len(parts) in (2, 3) and parts[-1] == "*" and all(
        valid_identifier(part) and "*" not in part for part in parts[:-1]
    )


def matches_filter(topic_filter: str, topic: str) -> bool:
    return topic.startswith(topic_filter[:-1]) if topic_filter.endswith("/*") else topic == topic_filter


def encode_text(value: str) -> bytes:
    encoded = value.encode("utf-8")
    if len(encoded) > 65535:
        raise ProtocolError("Text exceeds the 16-bit length field")
    return len(encoded).to_bytes(2, "big") + encoded


def encode_control(message: ControlMessage) -> bytes:
    header = (int(message.operation) << 5) | (int(message.function) << 3) | (int(message.sender) << 1)
    if message.function == Function.REQUEST and message.operation in (
        Operation.REGISTER, Operation.SUBSCRIBE, Operation.ANNOUNCE,
    ):
        if message.qos not in (1, 2):
            raise ProtocolError("QoS must be 1 or 2")
        header |= message.qos - 1
    data = bytes([header])
    if message.function == Function.NEGATION:
        return data + bytes([message.reason])
    if message.operation == Operation.OPEN:
        return data + encode_text(message.text) + message.udp_port.to_bytes(2, "big")
    if message.function == Function.SUCCESS or message.operation == Operation.CLOSE:
        return data
    return data + encode_text(message.text)


def decode_control(data: bytes | bytearray) -> tuple[ControlMessage, int] | None:
    if not data:
        return None
    header = data[0]
    try:
        operation = Operation(header >> 5)
        function = Function((header >> 3) & 3)
        sender = Role((header >> 1) & 3)
    except ValueError as exc:
        raise ProtocolError("Reserved function or sender") from exc
    if function == Function.NEGATION:
        return (ControlMessage(operation, function, sender, reason=data[1]), 2) if len(data) >= 2 else None
    if operation != Operation.OPEN and (function == Function.SUCCESS or operation == Operation.CLOSE):
        return ControlMessage(operation, function, sender), 1
    if len(data) < 3:
        return None
    text_length = int.from_bytes(data[1:3], "big")
    end = 3 + text_length
    extra = 2 if operation == Operation.OPEN else 0
    if len(data) < end + extra:
        return None
    try:
        text = bytes(data[3:end]).decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ProtocolError("Invalid UTF-8 field") from exc
    port = int.from_bytes(data[end:end + 2], "big") if operation == Operation.OPEN else 0
    qos = 1 + (header & 1) if function == Function.REQUEST and operation in (
        Operation.REGISTER, Operation.SUBSCRIBE, Operation.ANNOUNCE,
    ) else 1
    return ControlMessage(operation, function, sender, text, port, qos), end + extra
