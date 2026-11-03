from collections.abc import Callable
from dataclasses import dataclass
from enum import IntEnum
import socket
import threading
import time

from .Config import Endpoint
from .Messages import ProtocolError, valid_topic
from .Runtime import POLL_INTERVAL, Runtime


class EventKind(IntEnum):
    PUBLISH = 0
    DELIVER = 1
    ACK = 2
    FORWARD = 3


@dataclass(frozen=True)
class EventMessage:
    kind: EventKind
    transmission_id: int
    message_id: int = 0
    qos: int = 1
    topic: str = ""
    payload: bytes = b""


def encode_event(message: EventMessage) -> bytes:
    try:
        kind = EventKind(message.kind)
    except ValueError as exc:
        raise ProtocolError("Unknown EventCast kind") from exc
    if not 1 <= message.transmission_id < 2 ** 32:
        raise ProtocolError("Transmission ID must be a nonzero 32-bit integer")
    header = int(kind) << 6
    transmission = message.transmission_id.to_bytes(4, "big")
    if kind == EventKind.ACK:
        return bytes([header]) + transmission
    topic = message.topic.encode("utf-8")
    if message.qos not in (1, 2) or not valid_topic(message.topic):
        raise ProtocolError("Invalid EventCast topic or QoS")
    if not 1 <= message.message_id < 2 ** 32:
        raise ProtocolError("Publication ID must be a nonzero 32-bit integer")
    if len(topic) > 65535 or len(message.payload) > 65535:
        raise ProtocolError("EventCast field exceeds its length limit")
    if kind in (EventKind.DELIVER, EventKind.FORWARD):
        header |= (message.qos - 1) << 5
    data = b"".join((
        bytes([header]), transmission, message.message_id.to_bytes(4, "big"),
        len(topic).to_bytes(2, "big"), len(message.payload).to_bytes(2, "big"), topic, message.payload,
    ))
    if len(data) > 65507:
        raise ProtocolError("EventCast message exceeds the IPv4 UDP payload limit")
    return data


def decode_event(data: bytes) -> EventMessage:
    if not data:
        raise ProtocolError("Empty EventCast datagram")
    if len(data) > 65507:
        raise ProtocolError("EventCast message exceeds the IPv4 UDP payload limit")
    if data[0] & 0x1F:
        raise ProtocolError("Reserved EventCast bits must be zero")
    try:
        kind = EventKind(data[0] >> 6)
    except ValueError as exc:
        raise ProtocolError("Unknown EventCast kind") from exc
    if kind == EventKind.ACK:
        if len(data) != 5 or not int.from_bytes(data[1:5], "big"):
            raise ProtocolError("Invalid EventCast ACK length")
        return EventMessage(kind, int.from_bytes(data[1:5], "big"))
    if len(data) < 13:
        raise ProtocolError("Truncated EventCast header")
    # PUBLISH obtains its effective QoS from the registered flow, not this bit.
    qos = 1 + ((data[0] >> 5) & 1) if kind != EventKind.PUBLISH else 1
    transmission_id = int.from_bytes(data[1:5], "big")
    message_id = int.from_bytes(data[5:9], "big")
    topic_length = int.from_bytes(data[9:11], "big")
    payload_length = int.from_bytes(data[11:13], "big")
    if len(data) != 13 + topic_length + payload_length:
        raise ProtocolError("EventCast lengths do not match the datagram")
    try:
        topic = data[13:13 + topic_length].decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ProtocolError("Invalid EventCast topic encoding") from exc
    if qos not in (1, 2) or not valid_topic(topic) or not transmission_id or not message_id:
        raise ProtocolError("Invalid EventCast fields")
    return EventMessage(kind, transmission_id, message_id, qos, topic, data[13 + topic_length:])



class EventCast:
    def __init__(self, bind: Endpoint = ("0.0.0.0", 0), runtime: Runtime | None = None):
        self.runtime = runtime if runtime is not None else Runtime(threading.Event())
        self.socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.socket.bind(bind)
        self.socket.settimeout(0.1)
        self.port = self.socket.getsockname()[1]
        self.lock = threading.RLock()
        self.pending: dict[int, tuple[EventMessage, Endpoint]] = {}
        self.drained = threading.Event()
        self.drained.set()
        self.closed = threading.Event()
        self.next_transmission_id = 1
        self.thread: threading.Thread | None = None

    def start(self, handler: Callable[[EventMessage, Endpoint], None]) -> None:
        self.thread = self.runtime.start_thread(f"eventcast-{self.port}", lambda: self._receive_loop(handler))

    def _receive_loop(self, handler: Callable[[EventMessage, Endpoint], None]) -> None:
        while not self.closed.is_set():
            try:
                data, address = self.socket.recvfrom(65535)
            except socket.timeout:
                continue
            except OSError:
                if self.closed.is_set():
                    return
                raise
            try:
                message = decode_event(data)
            except ProtocolError:
                continue
            if message.kind == EventKind.ACK:
                with self.lock:
                    pending = self.pending.get(message.transmission_id)
                    if pending is not None and pending[1] == address:
                        del self.pending[message.transmission_id]
                        if not self.pending:
                            self.drained.set()
            else:
                # Application callbacks may take their own locks.
                handler(message, address)

    def send(self, kind: EventKind, address: Endpoint, topic: str, message_id: int,
             qos: int, payload: bytes) -> None:
        with self.lock:
            if self.closed.is_set():
                raise ConnectionError("EventCast socket is closed")
            if self.next_transmission_id >= 2 ** 32:
                raise ProtocolError("EventCast transmission ID exhausted")
            message = EventMessage(kind, self.next_transmission_id, message_id, qos, topic, payload)
            data = encode_event(message)
            self.next_transmission_id += 1
            self.pending[message.transmission_id] = message, address
            self.drained.clear()
        try:
            self.socket.sendto(data, address)
        except OSError:
            with self.lock:
                self.pending.pop(message.transmission_id, None)
                if not self.pending:
                    self.drained.set()
            raise

    def acknowledge(self, message: EventMessage, address: Endpoint) -> None:
        ack = encode_event(EventMessage(EventKind.ACK, message.transmission_id))
        self.socket.sendto(ack, address)

    def discard(self, address: Endpoint, keep: Callable[[EventMessage], bool] | None = None) -> None:
        with self.lock:
            self.pending = {
                key: value for key, value in self.pending.items()
                if value[1] != address or (keep is not None and keep(value[0]))
            }
            if not self.pending:
                self.drained.set()

    def drain(self, seconds: float, closed: threading.Event | None = None) -> None:
        deadline = time.monotonic() + seconds
        while not self.drained.is_set() and not self.runtime.stopping():
            if closed is not None and closed.is_set():
                return
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return
            self.drained.wait(min(POLL_INTERVAL, remaining))

    def close(self) -> None:
        self.closed.set()
        if self.thread is not None and self.thread is not threading.current_thread():
            self.thread.join()
        self.socket.close()
        with self.lock:
            self.pending.clear()
            self.drained.set()
