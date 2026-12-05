# Estado da sessão TCP, coordenação de pedidos e fecho com prazo.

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


# Enumera os quatro estados da sessão de controlo.
class SessionState(Enum):
    CLOSED = "closed"
    OPENING = "opening"
    OPEN = "open"
    CLOSING = "closing"


# Representa a rejeição de uma operação com o respetivo código.
class RequestRejected(ProtocolError):
    # Guarda o motivo remoto da rejeição para o chamador.
    def __init__(self, reason: int):
        super().__init__(f"SubControl request rejected: reason {reason}")
        self.reason = reason


# Guarda a resposta ou falha do pedido pendente.
@dataclass
class PendingRequest:
    operation: Operation
    completed: threading.Event = field(default_factory=threading.Event)
    response: ControlMessage | None = None
    failure: Exception | None = None
    close_sent: bool = False


# Gere uma sessão TCP com um pedido pendente por sentido.
class SubControl:
    # Configura o socket, os callbacks e o estado sincronizado da sessão.
    def __init__(self, connection: socket.socket, identifier: str, role: Role, udp_port: int,
                 on_request: Callable[["SubControl", ControlMessage], ControlMessage] | None = None,
                 on_closed: Callable[["SubControl"], None] | None = None,
                 runtime: Runtime | None = None, *,
                 on_open: Callable[["SubControl"], None] | None = None):
        self._socket = connection
        self._socket.settimeout(SOCKET_POLL_INTERVAL)
        self.identifier = identifier
        self.role = role
        self.udp_port = udp_port
        self.on_request = on_request
        self.on_closed = on_closed
        self.on_open = on_open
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
        self._peer_close_received = False
        self._reader_thread: threading.Thread | None = None

    # Expõe o sinal de cancelamento usado pelas threads que aguardam a sessão.
    @property
    def closed(self) -> threading.Event:
        return self._closed

    # Devolve o ID do participante negociado no OPEN.
    @property
    def remote_id(self) -> str:
        return self._remote_id

    # Devolve o papel do participante remoto.
    @property
    def remote_role(self) -> Role | None:
        return self._remote_role

    # Devolve o endereço UDP remoto negociado no OPEN.
    @property
    def remote_udp(self) -> Endpoint | None:
        return self._remote_udp

    # Devolve o IP do extremo remoto da ligação TCP.
    @property
    def peer_ip(self) -> str:
        return self._socket.getpeername()[0]

    # Devolve o IP local escolhido para a ligação TCP.
    @property
    def local_ip(self) -> str:
        return self._socket.getsockname()[0]

    # Lê o estado da sessão sob o respetivo bloqueio.
    @property
    def state(self) -> SessionState:
        with self._state_lock:
            return self._state

    # Inicia a thread que lê e encaminha as mensagens de controlo recebidas.
    def start(self) -> None:
        self._reader_thread = self.runtime.start_thread(
            f"subcontrol-{self.identifier}-{self._socket.fileno()}", self._read_loop,
        )

    # Codifica e escreve uma mensagem completa na ligação TCP.
    def send(self, message: ControlMessage) -> None:
        data = encode_control(message)
        with self._send_lock:
            if message.operation == Operation.CLOSE and message.function == Function.REQUEST:
                with self._state_lock:
                    if self._peer_close_received:
                        return
                    if self._pending is not None and self._pending.operation == Operation.CLOSE:
                        # A resposta ao vizinho só pode sair depois deste envio.
                        self._pending.close_sent = True
            self._socket.sendall(data)

    # Constrói a resposta de sucesso ou negação para um pedido recebido.
    def response(self, request: ControlMessage, reason: Reason | None = None) -> ControlMessage:
        return ControlMessage(
            request.operation, Function.SUCCESS if reason is None else Function.NEGATION,
            self.role, self.identifier if request.operation == Operation.OPEN else "",
            self.udp_port, reason=int(reason) if reason is not None else 0,
        )

    # Envia uma operação e espera pela resposta até ao prazo do pedido.
    def request(self, operation: Operation, text: str = "", udp_port: int = 0,
                qos: int = 1, timeout: float = RESPONSE_TIMEOUT, *,
                listen_port: int = 0, peer_data: bytes = b"") -> ControlMessage:
        deadline = time.monotonic() + timeout
        if not self._request_lock.acquire(timeout=max(0.0, timeout)):
            raise TimeoutError("Another SubControl request is still pending")
        pending = PendingRequest(operation)
        try:
            with self._state_lock:
                expected = SessionState.CLOSED if operation == Operation.OPEN else SessionState.OPEN
                joining_peer_close = (
                    operation == Operation.CLOSE and self._peer_close_received
                    and self._state == SessionState.CLOSING
                )
                if self._closed.is_set() or (self._state != expected and not joining_peer_close):
                    raise ConnectionError("SubControl session is not ready for this request")
                if self.runtime.stopping() and operation != Operation.CLOSE:
                    raise InterruptedError("Process is stopping")
                if operation == Operation.OPEN:
                    self._state = SessionState.OPENING
                elif operation == Operation.CLOSE:
                    self._state = SessionState.CLOSING
                self._pending = pending
            self.send(ControlMessage(operation, Function.REQUEST, self.role, text, udp_port, qos,
                                     listen_port=listen_port, peer_data=peer_data))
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

    # Lê mensagens incrementais em TCP e encaminha-as de acordo com a função.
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

    # Verifica o estado e os campos e trata ou delega o pedido recebido.
    def _handle_request(self, message: ControlMessage) -> None:
        with self._state_lock:
            close_request = message.operation == Operation.CLOSE and self._state in (
                SessionState.OPEN, SessionState.CLOSING,
            )
            if close_request:
                self._peer_close_received = True
                self._state = SessionState.CLOSING
                wait_for_response = (
                    self._pending is not None and self._pending.operation == Operation.CLOSE
                    and self._pending.close_sent
                )
            expected = SessionState.CLOSED if message.operation == Operation.OPEN else SessionState.OPEN
            valid_state = self._state == expected
        if close_request:
            self.send(self.response(message))
            if not wait_for_response:
                self.abort(confirmed_peer_close=message.sender)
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
        # Os callbacks da aplicação podem usar o bloqueio do broker, por isso a sessão liberta o seu.
        response = self.on_request(self, message)
        with self._state_lock:
            if self._closed.is_set():
                return
            if message.operation == Operation.OPEN and response.function == Function.SUCCESS:
                self._state = SessionState.OPEN
        self.send(response)
        if message.operation == Operation.OPEN and response.function == Function.SUCCESS and self.on_open is not None:
            self.on_open(self)

    # Associa a resposta ao pedido pendente e aplica a transição de estado.
    def _handle_response(self, message: ControlMessage) -> None:
        opened = False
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
                    self._peer_close_received = False
                pending.failure = RequestRejected(message.reason)
            else:
                if message.operation == Operation.OPEN:
                    if message.sender != Role.BROKER or not valid_identifier(message.text) or not message.udp_port:
                        raise ProtocolError("Invalid OPEN response")
                    self._remote_id = message.text
                    self._remote_role = message.sender
                    self._remote_udp = self._socket.getpeername()[0], message.udp_port
                    self._state = SessionState.OPEN
                    opened = True
                elif message.operation == Operation.CLOSE:
                    self._state = SessionState.CLOSED
                pending.response = message
            if not opened or self.on_open is None:
                pending.completed.set()
        if opened and self.on_open is not None:
            # Instala o vizinho antes de ler outro pedido da ligação.
            self.on_open(self)
            pending.completed.set()
        if message.operation == Operation.CLOSE and message.function == Function.SUCCESS:
            self.abort()

    # Fecha imediatamente, desbloqueia pedidos pendentes e avisa a aplicação.
    def abort(self, *, confirmed_peer_close: Role | None = None) -> None:
        with self._state_lock:
            if self._closed.is_set():
                return
            self._state = SessionState.CLOSED
            self._closed.set()
            if self._pending is not None and not self._pending.completed.is_set():
                if confirmed_peer_close is not None and self._pending.operation == Operation.CLOSE:
                    # A confirmação que enviámos conclui também o fecho local cancelado.
                    self._pending.response = ControlMessage(Operation.CLOSE, Function.SUCCESS, confirmed_peer_close)
                else:
                    self._pending.failure = ConnectionError("SubControl connection closed")
                self._pending.completed.set()
        try:
            self._socket.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        self._socket.close()
        if self.on_closed is not None:
            self.on_closed(self)

    # Tenta concluir o CLOSE e espera pela thread de leitura.
    def close(self) -> None:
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


# Liga dentro do prazo TCP e completa a troca de OPEN.
def connect(identifier: str, role: Role, udp_port: int, address: Endpoint,
            runtime: Runtime, *, source_ip: str | None = None, listen_port: int = 0,
            connect_budget: float | None = None,
            on_request: Callable[[SubControl, ControlMessage], ControlMessage] | None = None,
            on_closed: Callable[[SubControl], None] | None = None,
            on_open: Callable[[SubControl], None] | None = None) -> SubControl:
    deadline = time.monotonic() + (CONNECT_TIMEOUT if connect_budget is None else connect_budget)
    if runtime.deadline is not None:
        deadline = min(deadline, runtime.deadline)
    while not runtime.stopping():
        connection = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            connection.close()
            raise TimeoutError("Broker connection deadline expired")
        connection.settimeout(remaining)
        try:
            if source_ip is not None:
                connection.bind((source_ip, 0))
            connection.connect(address)
            break
        except OSError:
            connection.close()
            if time.monotonic() >= deadline:
                raise
            runtime.wait(CONNECT_RETRY_INTERVAL)
    else:
        raise InterruptedError("Stopped before connecting to the broker")
    control = SubControl(connection, identifier, role, udp_port, on_request, on_closed, runtime, on_open=on_open)
    try:
        control.start()
        control.request(Operation.OPEN, identifier, udp_port, listen_port=listen_port)
    except BaseException:
        control.close()
        raise
    return control
