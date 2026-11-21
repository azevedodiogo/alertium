# Operações SubControl, mensagens de controlo e descodificação binária incremental.

from dataclasses import dataclass
from enum import IntEnum

from ...common.identifiers import valid_identifier
from ..errors import ProtocolError


# Enumera os papéis codificados no campo do emissor.
class Role(IntEnum):
    PUBLISHER = 0
    SUBSCRIBER = 1
    BROKER = 2


# Enumera as operações de sessão, registo, subscrição e comunicação entre brokers.
class Operation(IntEnum):
    OPEN = 0
    CLOSE = 1
    REGISTER = 2
    UNREGISTER = 3
    SUBSCRIBE = 4
    UNSUBSCRIBE = 5
    ANNOUNCE = 6
    WITHDRAW = 7


# Enumera os códigos de pedido, sucesso e negação.
class Function(IntEnum):
    REQUEST = 0
    SUCCESS = 1
    NEGATION = 2


# Enumera os motivos de rejeição de uma operação.
class Reason(IntEnum):
    UNSPECIFIED = 0
    INVALID_STATE = 1
    INVALID_ROLE = 2
    INVALID_FIELD = 3
    DUPLICATE_ID = 4
    TOPIC_IN_USE = 5
    UNSUPPORTED = 6


# Representa uma mensagem SubControl com os campos próprios da operação.
@dataclass(frozen=True, slots=True)
class ControlMessage:
    operation: Operation
    function: Function
    sender: Role
    text: str = ""
    udp_port: int = 0
    qos: int = 1
    reason: int = 0
    listen_port: int = 0
    peer_data: bytes = b""


# Identifica as operações que usam o formato binário entre brokers.
def _peer_update(operation: Operation, sender: Role) -> bool:
    return sender == Role.BROKER and operation in (Operation.ANNOUNCE, Operation.WITHDRAW)


# Prefixa os bytes UTF-8 com um comprimento de dois bytes.
def encode_text(value: str) -> bytes:
    encoded = value.encode("utf-8")
    if len(encoded) > 65535:
        raise ProtocolError("Text exceeds the 16-bit length field")
    return len(encoded).to_bytes(2, "big") + encoded


# Codifica o byte de controlo e os campos exigidos pela operação.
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
        data += encode_text(message.text) + message.udp_port.to_bytes(2, "big")
        if message.sender == Role.BROKER and message.function == Function.REQUEST:
            if not 1 <= message.listen_port <= 65535:
                raise ProtocolError("Broker OPEN requires a TCP listening port")
            data += message.listen_port.to_bytes(2, "big")
        return data
    if message.function == Function.SUCCESS or message.operation == Operation.CLOSE:
        return data
    if _peer_update(message.operation, message.sender):
        body_length = len(message.peer_data) - 1
        if not 0 <= body_length <= 65535:
            raise ProtocolError("Invalid broker control payload length")
        return data + body_length.to_bytes(2, "big") + message.peer_data
    if message.peer_data:
        raise ProtocolError("Unexpected broker control payload")
    return data + encode_text(message.text)


# Descodifica uma mensagem completa ou aguarda mais bytes de TCP.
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
    broker_open = operation == Operation.OPEN and sender == Role.BROKER and function == Function.REQUEST
    if broker_open:
        extra += 2
    peer_update = _peer_update(operation, sender)
    if peer_update:
        extra += 1
    if len(data) < end + extra:
        return None
    qos = 1 + (header & 1) if function == Function.REQUEST and operation in (
        Operation.REGISTER, Operation.SUBSCRIBE, Operation.ANNOUNCE,
    ) else 1
    if peer_update:
        return ControlMessage(operation, function, sender, qos=qos, peer_data=bytes(data[3:end + 1])), end + 1
    try:
        text = bytes(data[3:end]).decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ProtocolError("Invalid UTF-8 field") from exc
    port = int.from_bytes(data[end:end + 2], "big") if operation == Operation.OPEN else 0
    listen_port = int.from_bytes(data[end + 2:end + 4], "big") if broker_open else 0
    return ControlMessage(operation, function, sender, text, port, qos, listen_port=listen_port), end + extra
