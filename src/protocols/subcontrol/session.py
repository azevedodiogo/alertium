"""TCP session state, request/response coordination and bounded shutdown."""

from collections.abc import Callable
from dataclasses import dataclass, field
from enum import Enum
import socket
import threading
import time

from ...common.config import Endpoint
from .messages import ControlMessage, Function, Operation, Reason, Role, decode_control, encode_control
from ..errors import ProtocolError
from ...common.identifiers import valid_identifier
from ...common.runtime import POLL_INTERVAL, Runtime


RESPONSE_TIMEOUT = 5.0
CONNECT_TIMEOUT = 5.0
CONNECT_RETRY_INTERVAL = 0.05
CLOSE_TIMEOUT = 1.0
SOCKET_POLL_INTERVAL = 0.1


class SessionState(Enum):
    CLOSED = "closed"
    OPENING = "opening"
    OPEN = "open"
    CLOSING = "closing"


class RequestRejected(ProtocolError):
    """A parsed operation was refused; reason is the one-byte protocol code."""

    def __init__(self, reason: int):
        super().__init__(f"SubControl request rejected: reason {reason}")
        self.reason = reason


@dataclass
class PendingRequest:
    operation: Operation
    completed: threading.Event = field(default_factory=threading.Event)
    response: ControlMessage | None = None
    failure: Exception | None = None


class SubControl:
    """Keep one pending request per direction while the reader handles peer requests."""

    def __init__(self, connection: socket.socket, identifier: str, role: Role, udp_port: int,
                 on_request: Callable[["SubControl", ControlMessage], ControlMessage] | None = None,
                 on_closed: Callable[["SubControl"], None] | None = None,
                 runtime: Runtime | None = None):
        self._socket = connection
        self._socket.settimeout(SOCKET_POLL_INTERVAL)
        self.identifier = identifier
        self.role = role
        self.udp_port = udp_port
        self.on_request = on_request
        self.on_closed = on_closed
        self.runtime = runtime if runtime is not None else Runtime(threading.Event())
        self._remote_id = ""
        self._remote_role: Role | None = None
        self._remote_udp: Endpoint | None = None
        self._state = SessionState.CLOSED
        self._state_lock = threading.RLock()
        self._closed = threading.Event()
        self._request_lock = threading.Lock()
        self._send_lock = threading.Lock()
        self._pending: PendingRequest | None = None
        self._reader_thread: threading.Thread | None = None

    @property
    def closed(self) -> threading.Event:
        """Cancellation signal for owners to observe while waiting on other work."""
        return self._closed

    @property
    def remote_id(self) -> str:
        return self._remote_id

    @property
    def remote_role(self) -> Role | None:
        return self._remote_role

    @property
    def remote_udp(self) -> Endpoint | None:
        return self._remote_udp

    @property
    def peer_ip(self) -> str:
        return self._socket.getpeername()[0]

    @property
    def state(self) -> SessionState:
        with self._state_lock:
            return self._state

    def start(self) -> None:
        """Start the session reader; TCP delivery never substitutes operation acceptance."""
        self._reader_thread = self.runtime.start_thread(
            f"subcontrol-{self.identifier}-{self._socket.fileno()}", self._read_loop,
        )

    def send(self, message: ControlMessage) -> None:
        data = encode_control(message)
        with self._send_lock:
            self._socket.sendall(data)

    def response(self, request: ControlMessage, reason: Reason | None = None) -> ControlMessage:
        return ControlMessage(
            request.operation, Function.SUCCESS if reason is None else Function.NEGATION,
            self.role, self.identifier if request.operation == Operation.OPEN else "",
            self.udp_port, reason=int(reason) if reason is not None else 0,
        )

    def request(self, operation: Operation, text: str = "", udp_port: int = 0,
                qos: int = 1, timeout: float = RESPONSE_TIMEOUT) -> ControlMessage:
        """Send an operation and wait for matching success or negation within timeout."""
        deadline = time.monotonic() + timeout
        if not self._request_lock.acquire(timeout=max(0.0, timeout)):
            raise TimeoutError("Another SubControl request is still pending")
        pending = PendingRequest(operation)
        try:
            with self._state_lock:
                expected = SessionState.CLOSED if operation == Operation.OPEN else SessionState.OPEN
                if self._closed.is_set() or self._state != expected:
                    raise ConnectionError("SubControl session is not ready for this request")
                if self.runtime.stopping() and operation != Operation.CLOSE:
                    raise InterruptedError("Process is stopping")
                if operation == Operation.OPEN:
                    self._state = SessionState.OPENING
                elif operation == Operation.CLOSE:
                    self._state = SessionState.CLOSING
                self._pending = pending
            self.send(ControlMessage(operation, Function.REQUEST, self.role, text, udp_port, qos))
            while not pending.completed.is_set():
                if self.runtime.stopping() and operation != Operation.CLOSE:
                    raise InterruptedError("Process is stopping")
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError("SubControl response deadline expired")
                pending.completed.wait(min(POLL_INTERVAL, remaining))
            if pending.failure is not None:
                raise pending.failure
            if pending.response is None:
                raise ProtocolError("Missing SubControl response")
            return pending.response
        except RequestRejected:
            if operation == Operation.OPEN:
                self.abort()
            raise
        except (OSError, ProtocolError):
            self.abort()
            raise
        finally:
            with self._state_lock:
                if self._pending is pending:
                    self._pending = None
            self._request_lock.release()

    def _read_loop(self) -> None:
        buffer = bytearray()
        try:
            while not self._closed.is_set():
                decoded = decode_control(buffer)
                if decoded is None:
                    try:
                        received = self._socket.recv(4096)
                    except socket.timeout:
                        continue
                    if not received:
                        if buffer:
                            raise ProtocolError("TCP closed with an incomplete control message")
                        break
                    buffer.extend(received)
                    continue
                message, consumed = decoded
                del buffer[:consumed]
                with self._state_lock:
                    if self._remote_role is not None and message.sender != self._remote_role:
                        raise ProtocolError("Sender role changed during the session")
                if message.function == Function.REQUEST:
                    self._handle_request(message)
                else:
                    self._handle_response(message)
        except (OSError, ProtocolError):
            pass
        finally:
            self.abort()

    def _handle_request(self, message: ControlMessage) -> None:
        with self._state_lock:
            close_request = message.operation == Operation.CLOSE and self._state in (
                SessionState.OPEN, SessionState.CLOSING,
            )
            closing_locally = self._pending is not None and self._pending.operation == Operation.CLOSE
            if close_request:
                self._state = SessionState.CLOSING
            expected = SessionState.CLOSED if message.operation == Operation.OPEN else SessionState.OPEN
            valid_state = self._state == expected
        if close_request:
            self.send(self.response(message))
            if not closing_locally:
                self.abort()
            return
        if not valid_state:
            self.send(self.response(message, Reason.INVALID_STATE))
            return
        if message.operation == Operation.OPEN:
            if not valid_identifier(message.text) or not 1 <= message.udp_port <= 65535:
                self.send(self.response(message, Reason.INVALID_FIELD))
                return
            address = self._socket.getpeername()[0], message.udp_port
            with self._state_lock:
                if self._closed.is_set():
                    return
                self._remote_id = message.text
                self._remote_role = message.sender
                self._remote_udp = address
        if self.on_request is None:
            self.send(self.response(message, Reason.INVALID_ROLE))
            return
        # Application callbacks may acquire broker locks; never hold the session lock here.
        response = self.on_request(self, message)
        with self._state_lock:
            if self._closed.is_set():
                return
            if message.operation == Operation.OPEN and response.function == Function.SUCCESS:
                self._state = SessionState.OPEN
        self.send(response)

    def _handle_response(self, message: ControlMessage) -> None:
        with self._state_lock:
            pending = self._pending
            if pending is None or pending.operation != message.operation:
                raise ProtocolError("Unexpected SubControl response")
            if pending.completed.is_set():
                raise ProtocolError("Repeated SubControl response")
            if message.function == Function.NEGATION:
                if message.operation == Operation.OPEN:
                    self._state = SessionState.CLOSED
                elif message.operation == Operation.CLOSE:
                    self._state = SessionState.OPEN
                pending.failure = RequestRejected(message.reason)
            else:
                if message.operation == Operation.OPEN:
                    if message.sender != Role.BROKER or not valid_identifier(message.text) or not message.udp_port:
                        raise ProtocolError("Invalid OPEN response")
                    self._remote_id = message.text
                    self._remote_role = message.sender
                    self._remote_udp = self._socket.getpeername()[0], message.udp_port
                    self._state = SessionState.OPEN
                elif message.operation == Operation.CLOSE:
                    self._state = SessionState.CLOSED
                pending.response = message
            pending.completed.set()
        if message.operation == Operation.CLOSE and message.function == Function.SUCCESS:
            self.abort()

    def abort(self) -> None:
        """Close immediately and release waiting requests before notifying the owner."""
        with self._state_lock:
            if self._closed.is_set():
                return
            self._state = SessionState.CLOSED
            self._closed.set()
            if self._pending is not None and not self._pending.completed.is_set():
                self._pending.failure = ConnectionError("SubControl connection closed")
                self._pending.completed.set()
        try:
            self._socket.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        self._socket.close()
        if self.on_closed is not None:
            self.on_closed(self)

    def close(self) -> None:
        """Attempt orderly CLOSE once, then release the socket and reader thread."""
        deadline = time.monotonic() + CLOSE_TIMEOUT
        try:
            if self.state == SessionState.OPEN:
                self.request(Operation.CLOSE, timeout=CLOSE_TIMEOUT)
            elif self.state == SessionState.CLOSING:
                self._closed.wait(max(0.0, deadline - time.monotonic()))
        except (OSError, ProtocolError):
            pass
        finally:
            self.abort()
            if self._reader_thread is not None and self._reader_thread is not threading.current_thread():
                self._reader_thread.join()


def connect(identifier: str, role: Role, udp_port: int, address: Endpoint,
            runtime: Runtime) -> SubControl:
    deadline = time.monotonic() + CONNECT_TIMEOUT
    while not runtime.stopping():
        connection = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            connection.close()
            raise TimeoutError("Broker connection deadline expired")
        connection.settimeout(remaining)
        try:
            connection.connect(address)
            break
        except OSError:
            connection.close()
            if time.monotonic() >= deadline:
                raise
            runtime.wait(CONNECT_RETRY_INTERVAL)
    else:
        raise InterruptedError("Stopped before connecting to the broker")
    control = SubControl(connection, identifier, role, udp_port, runtime=runtime)
    control.start()
    try:
        control.request(Operation.OPEN, identifier, udp_port)
    except BaseException:
        control.close()
        raise
    return control
