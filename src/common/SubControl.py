from collections.abc import Callable
from dataclasses import dataclass, field
from enum import Enum
import socket
import threading
import time

from .Config import Endpoint
from .Messages import (
    ControlMessage, Function, Operation, ProtocolError, Reason, Role,
    decode_control, encode_control, valid_identifier,
)
from .Runtime import POLL_INTERVAL, Runtime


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
    def __init__(self, connection: socket.socket, identifier: str, role: Role, udp_port: int,
                 on_request: Callable[["SubControl", ControlMessage], ControlMessage] | None = None,
                 on_closed: Callable[["SubControl"], None] | None = None,
                 runtime: Runtime | None = None):
        self.socket = connection
        self.socket.settimeout(SOCKET_POLL_INTERVAL)
        self.identifier = identifier
        self.role = role
        self.udp_port = udp_port
        self.on_request = on_request
        self.on_closed = on_closed
        self.runtime = runtime if runtime is not None else Runtime(threading.Event())
        self.remote_id = ""
        self.remote_role: Role | None = None
        self.remote_udp: Endpoint | None = None
        self._state = SessionState.CLOSED
        self.state_lock = threading.RLock()
        self.closed = threading.Event()
        self.request_lock = threading.Lock()
        self.send_lock = threading.Lock()
        self.pending: PendingRequest | None = None
        self.thread: threading.Thread | None = None

    @property
    def state(self) -> SessionState:
        with self.state_lock:
            return self._state

    def start(self) -> None:
        self.thread = self.runtime.start_thread(
            f"subcontrol-{self.identifier}-{self.socket.fileno()}", self._read_loop,
        )

    def send(self, message: ControlMessage) -> None:
        data = encode_control(message)
        with self.send_lock:
            self.socket.sendall(data)

    def response(self, request: ControlMessage, reason: Reason | None = None) -> ControlMessage:
        return ControlMessage(
            request.operation, Function.SUCCESS if reason is None else Function.NEGATION,
            self.role, self.identifier if request.operation == Operation.OPEN else "",
            self.udp_port, reason=int(reason) if reason is not None else 0,
        )

    def request(self, operation: Operation, text: str = "", udp_port: int = 0,
                qos: int = 1, timeout: float = RESPONSE_TIMEOUT) -> ControlMessage:
        deadline = time.monotonic() + timeout
        if not self.request_lock.acquire(timeout=max(0.0, timeout)):
            raise TimeoutError("Another SubControl request is still pending")
        pending = PendingRequest(operation)
        try:
            with self.state_lock:
                expected = SessionState.CLOSED if operation == Operation.OPEN else SessionState.OPEN
                if self.closed.is_set() or self._state != expected:
                    raise ConnectionError("SubControl session is not ready for this request")
                if self.runtime.stopping() and operation != Operation.CLOSE:
                    raise InterruptedError("Process is stopping")
                if operation == Operation.OPEN:
                    self._state = SessionState.OPENING
                elif operation == Operation.CLOSE:
                    self._state = SessionState.CLOSING
                self.pending = pending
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
            with self.state_lock:
                if self.pending is pending:
                    self.pending = None
            self.request_lock.release()

    def _read_loop(self) -> None:
        buffer = bytearray()
        try:
            while not self.closed.is_set():
                decoded = decode_control(buffer)
                if decoded is None:
                    try:
                        received = self.socket.recv(4096)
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
                with self.state_lock:
                    if self.remote_role is not None and message.sender != self.remote_role:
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
        with self.state_lock:
            close_request = message.operation == Operation.CLOSE and self._state in (
                SessionState.OPEN, SessionState.CLOSING,
            )
            closing_locally = self.pending is not None and self.pending.operation == Operation.CLOSE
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
            address = self.socket.getpeername()[0], message.udp_port
            with self.state_lock:
                if self.closed.is_set():
                    return
                self.remote_id = message.text
                self.remote_role = message.sender
                self.remote_udp = address
        if self.on_request is None:
            self.send(self.response(message, Reason.INVALID_ROLE))
            return
        # Application callbacks may acquire broker locks; never hold the session lock here.
        response = self.on_request(self, message)
        with self.state_lock:
            if self.closed.is_set():
                return
            if message.operation == Operation.OPEN and response.function == Function.SUCCESS:
                self._state = SessionState.OPEN
        self.send(response)

    def _handle_response(self, message: ControlMessage) -> None:
        with self.state_lock:
            pending = self.pending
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
                    self.remote_id = message.text
                    self.remote_role = message.sender
                    self.remote_udp = self.socket.getpeername()[0], message.udp_port
                    self._state = SessionState.OPEN
                elif message.operation == Operation.CLOSE:
                    self._state = SessionState.CLOSED
                pending.response = message
            pending.completed.set()
        if message.operation == Operation.CLOSE and message.function == Function.SUCCESS:
            self.abort()

    def abort(self) -> None:
        with self.state_lock:
            if self.closed.is_set():
                return
            self._state = SessionState.CLOSED
            self.closed.set()
            if self.pending is not None and not self.pending.completed.is_set():
                self.pending.failure = ConnectionError("SubControl connection closed")
                self.pending.completed.set()
        try:
            self.socket.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        self.socket.close()
        if self.on_closed is not None:
            self.on_closed(self)

    def close(self) -> None:
        deadline = time.monotonic() + CLOSE_TIMEOUT
        try:
            if self.state == SessionState.OPEN:
                self.request(Operation.CLOSE, timeout=CLOSE_TIMEOUT)
            elif self.state == SessionState.CLOSING:
                self.closed.wait(max(0.0, deadline - time.monotonic()))
        except (OSError, ProtocolError):
            pass
        finally:
            self.abort()
            if self.thread is not None and self.thread is not threading.current_thread():
                self.thread.join()


def connect(identifier: str, role: Role, udp_port: int, address: Endpoint,
            runtime: Runtime) -> SubControl:
    deadline = time.monotonic() + CONNECT_TIMEOUT
    while not runtime.stopping():
        connection = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            connection.close()
            raise TimeoutError("Broker connection deadline expired")
        connection.settimeout(min(SOCKET_POLL_INTERVAL, remaining))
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
