from collections import deque
from collections.abc import Callable
from dataclasses import dataclass, field, replace
import errno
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
    ack_mask: int = 0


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
        if not 0 <= message.ack_mask < 2 ** 32:
            raise ProtocolError("Invalid 32-bit ACK mask")
        return bytes([header]) + transmission + message.ack_mask.to_bytes(4, "big")
    topic = message.topic.encode("utf-8")
    if message.qos not in (1, 2) or not valid_topic(message.topic):
        raise ProtocolError("Invalid EventCast topic or QoS")
    if not 1 <= message.message_id < 2 ** 32:
        raise ProtocolError("Publication ID must be a nonzero 32-bit integer")
    if len(topic) > 65535 or len(message.payload) > 65535:
        raise ProtocolError("EventCast field exceeds its length limit")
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
        if len(data) != 9:
            raise ProtocolError("Invalid EventCast ACK length")
        return EventMessage(kind, int.from_bytes(data[1:5], "big"), ack_mask=int.from_bytes(data[5:9], "big"))
    if len(data) < 13:
        raise ProtocolError("Truncated EventCast header")
    # PUBLISH carries the advertised QoS; the broker still trusts the registered flow.
    qos = 1 + ((data[0] >> 5) & 1)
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


WINDOW_SIZE = 32
INITIAL_RTO = 1.0
MIN_RTO = 0.2
MAX_RTO = 2.0
CLOCK_GRANULARITY = 0.001
ACK_EVERY = 2
ACK_DELAY = 0.02


@dataclass
class RtoEstimator:
    srtt: float | None = None
    rttvar: float = 0.0
    rto: float = INITIAL_RTO

    def observe(self, sample: float) -> None:
        sample = max(sample, CLOCK_GRANULARITY)
        if self.srtt is None:
            self.srtt = sample
            self.rttvar = sample / 2
        else:
            self.rttvar = 0.75 * self.rttvar + 0.25 * abs(self.srtt - sample)
            self.srtt = 0.875 * self.srtt + 0.125 * sample
        self.rto = min(MAX_RTO, max(MIN_RTO, self.srtt + max(CLOCK_GRANULARITY, 4 * self.rttvar)))


@dataclass
class PendingTransmission:
    message: EventMessage
    address: Endpoint
    data: bytes
    attempts: int = 0
    sent_at: float = 0.0
    due_at: float = 0.0
    timeout: float = INITIAL_RTO


@dataclass
class Outbox:
    queued: deque[int] = field(default_factory=deque)
    inflight: set[int] = field(default_factory=set)
    estimator: RtoEstimator = field(default_factory=RtoEstimator)
    last_progress: float | None = None
    next_sequence: int = 1
    cumulative: int = 0


@dataclass
class ReceiveWindow:
    cumulative: int = 0
    mask: int = 0
    unconfirmed_receipts: int = 0
    ack_due_at: float | None = None


class EventCast:
    def __init__(self, bind: Endpoint = ("0.0.0.0", 0), runtime: Runtime | None = None):
        self.runtime = runtime if runtime is not None else Runtime(threading.Event())
        self.socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.socket.bind(bind)
        self.socket.settimeout(0.1)
        self.port = self.socket.getsockname()[1]
        self.lock = threading.RLock()
        self.changed = threading.Condition(self.lock)
        self.pending: dict[int, PendingTransmission] = {}
        self.outboxes: dict[Endpoint, Outbox] = {}
        self.inboxes: dict[Endpoint, ReceiveWindow] = {}
        self.drained = threading.Event()
        self.drained.set()
        self.closed = threading.Event()
        self.next_pending_id = 1
        self.thread: threading.Thread | None = None
        self.sender_thread: threading.Thread | None = None

    def start(self, handler: Callable[[EventMessage, Endpoint], None]) -> None:
        self.thread = self.runtime.start_thread(f"eventcast-receive-{self.port}", lambda: self._receive_loop(handler))
        self.sender_thread = self.runtime.start_thread(f"eventcast-send-{self.port}", self._send_loop)

    def _send_datagram(self, data: bytes, address: Endpoint) -> None:
        try:
            self.socket.sendto(data, address)
        except OSError as exc:
            # Temporary network failures are recovered by the application timer.
            if not isinstance(exc, socket.timeout) and exc.errno not in (errno.ECONNREFUSED, errno.EHOSTUNREACH, errno.ENETUNREACH, errno.ENOBUFS):
                raise

    def _receive_loop(self, handler: Callable[[EventMessage, Endpoint], None]) -> None:
        while not self.closed.is_set():
            try:
                data, address = self.socket.recvfrom(65535)
            except (socket.timeout, ConnectionRefusedError):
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
                self._acknowledged(message.transmission_id, address, message.ack_mask)
            else:
                with self.lock:
                    cumulative = self.inboxes.get(address, ReceiveWindow()).cumulative
                if message.transmission_id > cumulative + WINDOW_SIZE:
                    continue
                # Even repeated G1 transmissions must reach the application.
                handler(message, address)

    def _acknowledged(self, cumulative: int, address: Endpoint, mask: int = 0) -> None:
        with self.changed:
            outbox = self.outboxes.get(address)
            if outbox is None or cumulative < 0 or cumulative >= outbox.next_sequence or not 0 <= mask < 2 ** 32:
                return
            # Reject claims about sequence numbers that have never been sent.
            if mask and cumulative + mask.bit_length() >= outbox.next_sequence:
                return
            confirmed = []
            for key in outbox.inflight:
                pending = self.pending[key]
                sequence = pending.message.transmission_id
                distance = sequence - cumulative - 1
                if sequence <= cumulative or 0 <= distance < WINDOW_SIZE and mask & (1 << distance):
                    confirmed.append(key)
            now = time.monotonic()
            # Take at most one sample per ACK; avoid ambiguous cumulative samples.
            if confirmed and all(self.pending[key].attempts == 1 for key in confirmed):
                latest = max((self.pending[key] for key in confirmed), key=lambda pending: pending.message.transmission_id)
                outbox.estimator.observe(now - latest.sent_at)
            for key in confirmed:
                del self.pending[key]
                outbox.inflight.remove(key)
            outbox.cumulative = max(outbox.cumulative, cumulative)
            if confirmed:
                outbox.last_progress = now if outbox.inflight or outbox.queued else None
            if not self.pending:
                self.drained.set()
            self.changed.notify_all()

    def _transmit(self, pending: PendingTransmission, outbox: Outbox) -> None:
        # Called with the state lock so cancellation cannot race a wire send.
        now = time.monotonic()
        pending.timeout = outbox.estimator.rto if pending.attempts == 0 else min(MAX_RTO, pending.timeout * 2)
        pending.attempts += 1
        pending.sent_at = now
        pending.due_at = now + pending.timeout
        self._send_datagram(pending.data, pending.address)

    def _send_loop(self) -> None:
        with self.changed:
            while not self.closed.is_set() and not self.runtime.stopping():
                now = time.monotonic()
                next_due = now + POLL_INTERVAL
                for address, inbox in self.inboxes.items():
                    if inbox.ack_due_at is not None:
                        if inbox.ack_due_at <= now:
                            self._send_ack(address, inbox)
                        else:
                            next_due = min(next_due, inbox.ack_due_at)
                for outbox in self.outboxes.values():
                    for transmission_id in tuple(outbox.inflight):
                        pending = self.pending[transmission_id]
                        if pending.due_at <= now:
                            self._transmit(pending, outbox)
                        next_due = min(next_due, pending.due_at)
                    while outbox.queued and outbox.next_sequence <= outbox.cumulative + WINDOW_SIZE:
                        if outbox.next_sequence >= 2 ** 32:
                            raise ProtocolError("EventCast transmission ID exhausted")
                        key = outbox.queued.popleft()
                        outbox.inflight.add(key)
                        pending = self.pending[key]
                        pending.message = replace(pending.message, transmission_id=outbox.next_sequence)
                        pending.data = encode_event(pending.message)
                        outbox.next_sequence += 1
                        self._transmit(pending, outbox)
                        next_due = min(next_due, pending.due_at)
                self.changed.wait(max(0.0, next_due - time.monotonic()))

    def send(self, kind: EventKind, address: Endpoint, topic: str, message_id: int, qos: int, payload: bytes) -> None:
        if kind == EventKind.ACK:
            raise ProtocolError("Use acknowledge() to send an ACK")
        with self.changed:
            if self.closed.is_set():
                raise ConnectionError("EventCast socket is closed")
            # Validate before queueing; the wire sequence is assigned on first send.
            message = EventMessage(kind, 1, message_id, qos, topic, payload)
            encode_event(message)
            key = self.next_pending_id
            self.next_pending_id += 1
            self.pending[key] = PendingTransmission(replace(message, transmission_id=0), address, b"")
            outbox = self.outboxes.setdefault(address, Outbox())
            if outbox.last_progress is None:
                outbox.last_progress = time.monotonic()
            outbox.queued.append(key)
            self.drained.clear()
            self.changed.notify_all()

    def acknowledge(self, message: EventMessage, address: Endpoint) -> None:
        if message.kind == EventKind.ACK or message.transmission_id < 1:
            raise ProtocolError("Only data transmissions can be acknowledged")
        with self.changed:
            inbox = self.inboxes.setdefault(address, ReceiveWindow())
            distance = message.transmission_id - inbox.cumulative - 1
            had_gap = bool(inbox.mask)
            repeated = distance < 0 or 0 <= distance < WINDOW_SIZE and bool(inbox.mask & (1 << distance))
            if 0 <= distance < WINDOW_SIZE:
                inbox.mask |= 1 << distance
                while inbox.mask & 1:
                    inbox.cumulative += 1
                    inbox.mask >>= 1
            inbox.unconfirmed_receipts += 1
            if self.closed.is_set() or repeated or had_gap or distance != 0 or inbox.unconfirmed_receipts >= ACK_EVERY:
                self._send_ack(address, inbox)
            elif inbox.ack_due_at is None:
                # Never postpone the deadline when another receipt arrives.
                inbox.ack_due_at = time.monotonic() + ACK_DELAY
            self.changed.notify_all()

    def _send_ack(self, address: Endpoint, inbox: ReceiveWindow) -> None:
        # Called with the transport lock; the snapshot cannot race a newer ACK.
        ack = encode_event(EventMessage(EventKind.ACK, inbox.cumulative, ack_mask=inbox.mask))
        self._send_datagram(ack, address)
        inbox.unconfirmed_receipts = 0
        inbox.ack_due_at = None

    def discard(self, address: Endpoint, keep: Callable[[EventMessage], bool] | None = None) -> None:
        with self.changed:
            outbox = self.outboxes.get(address)
            if keep is None:
                self.inboxes.pop(address, None)
            if outbox is None:
                return
            # Cancellation removes unnumbered queued entries. Sent entries must
            # still be acknowledged so the cumulative sequence has no holes.
            candidates = (*outbox.queued, *outbox.inflight) if keep is None else tuple(outbox.queued)
            removed = {key for key in candidates if keep is None or not keep(self.pending[key].message)}
            for key in removed:
                del self.pending[key]
            outbox.queued = deque(key for key in outbox.queued if key not in removed)
            outbox.inflight.difference_update(removed)
            if not outbox.queued and not outbox.inflight:
                outbox.last_progress = None
            if keep is None:
                del self.outboxes[address]
            if not self.pending:
                self.drained.set()
            self.changed.notify_all()

    def expire(self, address: Endpoint, seconds: float) -> bool:
        with self.changed:
            outbox = self.outboxes.get(address)
            if outbox is None or outbox.last_progress is None:
                return False
            if time.monotonic() - outbox.last_progress < seconds:
                return False
            self.discard(address)
            return True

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
        with self.changed:
            self.closed.set()
            self.changed.notify_all()
        for thread in (self.sender_thread, self.thread):
            if thread is not None and thread is not threading.current_thread():
                thread.join()
        with self.lock:
            # The receive callback may finish after the sender thread has stopped.
            for address, inbox in self.inboxes.items():
                if inbox.ack_due_at is not None:
                    self._send_ack(address, inbox)
            self.socket.close()
            self.pending.clear()
            self.outboxes.clear()
            self.inboxes.clear()
            self.drained.set()
