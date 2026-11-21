# Transporte UDP com threads e módulos próprios para estado e codificação.

from collections.abc import Callable, Iterable
import errno
import socket
import threading
import time

from ...common.config import Endpoint
from .deadlines import DeadlineQueue
from .messages import EventKind, EventMessage, PreparedEvent, decode_event, encode_event, prepare_event
from ..errors import ProtocolError
from .reliability import ACK_DELAY, ACK_EVERY, MAX_RTO, WINDOW_SIZE, PendingTransmission, ReceiveWindow, SendWindow
from ...common.runtime import POLL_INTERVAL, Runtime


EventHandler = Callable[[EventMessage, Endpoint], None]
_TRANSIENT_SEND_ERRORS = frozenset((errno.ECONNREFUSED, errno.EHOSTUNREACH, errno.ENETUNREACH, errno.ENOBUFS))


# Gere a comunicação UDP com filas por destino e threads guiadas por prazos.
class EventCast:
    # Associa o socket UDP ao endereço e inicializa o estado partilhado.
    def __init__(self, bind: Endpoint = ("0.0.0.0", 0), runtime: Runtime | None = None):
        self._runtime = runtime if runtime is not None else Runtime(threading.Event())
        self._socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self._socket.bind(bind)
        self._socket.settimeout(0.1)
        self._port = self._socket.getsockname()[1]
        self._lock = threading.RLock()
        self._changed = threading.Condition(self._lock)
        self._send_windows: dict[Endpoint, SendWindow] = {}
        self._receive_windows: dict[Endpoint, ReceiveWindow] = {}
        self._deadlines: DeadlineQueue[Endpoint] = DeadlineQueue()
        self._pending_count = 0
        self._drained = threading.Event()
        self._drained.set()
        self._closed = threading.Event()
        self._receiver_thread: threading.Thread | None = None
        self._sender_thread: threading.Thread | None = None

    # Devolve a porta UDP associada ao transporte.
    @property
    def port(self) -> int:
        return self._port

    # Conta as transmissões em fila ou por confirmar de todos os destinos.
    @property
    def pending_count(self) -> int:
        with self._lock:
            return self._pending_count

    # Indica se todas as filas e transmissões em trânsito terminaram.
    @property
    def is_drained(self) -> bool:
        return self._drained.is_set()

    # Inicia as threads de receção e de envio por prazos.
    def start(self, handler: EventHandler | None = None) -> None:
        with self._lock:
            if self._closed.is_set() or self._receiver_thread is not None:
                raise RuntimeError("EventCast cannot be started twice or after closing")
            self._receiver_thread = self._runtime.start_thread(f"eventcast-receive-{self.port}", lambda: self._receive_loop(handler))
            self._sender_thread = self._runtime.start_thread(f"eventcast-send-{self.port}", self._send_loop)

    # Envia o datagrama e deixa os erros transitórios para o mecanismo de reenvio.
    def _send_datagram(self, data: bytes, address: Endpoint) -> None:
        try:
            self._socket.sendto(data, address)
        except OSError as exc:
            if not isinstance(exc, socket.timeout) and exc.errno not in _TRANSIENT_SEND_ERRORS:
                raise

    # Descodifica datagramas e encaminha os ACKs e os dados para os seus tratamentos.
    def _receive_loop(self, handler: EventHandler | None) -> None:
        while not self._closed.is_set():
            try:
                data, address = self._socket.recvfrom(65535)
            except (socket.timeout, ConnectionRefusedError):
                continue
            except OSError:
                if self._closed.is_set():
                    return
                raise
            try:
                message = decode_event(data)
            except ProtocolError:
                continue
            if message.kind == EventKind.ACK:
                self._acknowledged(message.transmission_id, address, message.ack_mask)
            elif handler is not None:
                with self._lock:
                    inbox = self._receive_windows.get(address)
                    cumulative = inbox.cumulative if inbox is not None else 0
                if message.transmission_id <= cumulative + WINDOW_SIZE:
                    # Os dados G1 repetidos chegam à aplicação, que decide se os regista.
                    handler(message, address)

    # Acorda o emissor quando o destino ganha um prazo mais próximo.
    def _schedule(self, address: Endpoint, deadline: float) -> None:
        # O chamador mantém o bloqueio. Cada vizinho tem um só prazo ativo.
        if self._deadlines.schedule(address, deadline):
            self._changed.notify_all()

    # Aplica o ACK à janela do destino e acorda o trabalho bloqueado.
    def _acknowledged(self, cumulative: int, address: Endpoint, mask: int = 0) -> None:
        with self._changed:
            window = self._send_windows.get(address)
            if window is None:
                return
            now = time.monotonic()
            count = window.acknowledge(cumulative, mask, now)
            if count is None:
                return
            self._pending_count -= count
            if not self._pending_count:
                self._drained.set()
            self._schedule(address, now)

    # Envia ou reenvia uma transmissão numerada e define o próximo prazo.
    def _transmit(self, pending: PendingTransmission, window: SendWindow, address: Endpoint, fast: bool = False) -> None:
        # Mantém o bloqueio durante sendto para evitar corridas com o cancelamento.
        now = time.monotonic()
        if pending.attempts:
            window.congestion.lost(window.next_sequence - 1, timeout=not fast)
        if not pending.attempts:
            pending.retry_interval = window.estimator.rto
        elif not fast:
            pending.retry_interval = min(MAX_RTO, pending.retry_interval * 2)
        pending.fast_retransmit_pending = False
        pending.attempts += 1
        pending.last_sent_at = now
        pending.retry_at = now + pending.retry_interval
        self._send_datagram(pending.data, address)

    # Espera pelo próximo prazo e serve os destinos com trabalho pronto.
    def _send_loop(self) -> None:
        with self._changed:
            while not self._closed.is_set() and not self._runtime.stopping():
                now = time.monotonic()
                address = self._deadlines.pop_ready(now)
                if address is not None:
                    self._service_peer(address, now)
                    continue
                deadline = self._deadlines.next_deadline()
                if self._runtime.deadline is not None:
                    deadline = self._runtime.deadline if deadline is None else min(deadline, self._runtime.deadline)
                timeout = None if deadline is None else max(0.0, deadline - now)
                self._changed.wait(timeout)

    # Trata o ACK e os dados a enviar para o destino e agenda o próximo prazo.
    def _service_peer(self, address: Endpoint, now: float) -> None:
        deadline = None
        inbox = self._receive_windows.get(address)
        if inbox is not None and inbox.ack_due_at is not None:
            if inbox.ack_due_at <= now:
                self._send_ack(address, inbox)
            else:
                deadline = inbox.ack_due_at
        window = self._send_windows.get(address)
        if window is not None:
            send_due = self._send_window(window, address, now)
            if send_due is not None:
                deadline = send_due if deadline is None else min(deadline, send_due)
        if deadline is not None:
            self._deadlines.schedule(address, deadline)

    # Recupera perdas e envia dados novos dentro das janelas do destino.
    def _send_window(self, window: SendWindow, address: Endpoint, now: float) -> float | None:
        if window.timeout_pending is None:
            expired = [sequence for sequence, pending in window.inflight.items() if pending.retry_at <= now]
            if expired:
                window.timeout_pending = min(expired)
        if window.timeout_pending is not None:
            pending = window.inflight[window.timeout_pending]
            if pending.retry_at <= now:
                self._transmit(pending, window, address)
            return pending.retry_at
        deadline = None
        for pending in window.inflight.values():
            if pending.fast_retransmit_pending:
                self._transmit(pending, window, address, fast=True)
            deadline = pending.retry_at if deadline is None else min(deadline, pending.retry_at)
        while window.can_send:
            pending = window.start_next()
            self._transmit(pending, window, address)
            deadline = pending.retry_at if deadline is None else min(deadline, pending.retry_at)
        return deadline

    # Coloca a mensagem preparada na fila e agenda o envio.
    def _enqueue(self, address: Endpoint, prepared: PreparedEvent, now: float) -> None:
        window = self._send_windows.get(address)
        if window is None:
            window = SendWindow()
            self._send_windows[address] = window
        window.enqueue(prepared)
        if window.last_progress is None:
            window.last_progress = now
        self._pending_count += 1
        self._drained.clear()
        self._schedule(address, now)

    # Prepara e enfileira os dados sem esperar por espaço na janela ou por ACK.
    def send(self, kind: EventKind, address: Endpoint, topic: str, publication_id: int, qos: int, payload: bytes) -> None:
        prepared = prepare_event(kind, topic, publication_id, qos, payload)
        self.enqueue(address, prepared)

    # Enfileira o datagrama preparado se couber nos limites do destino.
    def enqueue(self, address: Endpoint, prepared: PreparedEvent, *,
                max_pending: int | None = None, max_bytes: int | None = None) -> bool:
        with self._changed:
            if self._closed.is_set():
                raise ConnectionError("EventCast socket is closed")
            window = self._send_windows.get(address)
            count = window.pending_count if window is not None else 0
            size = window.pending_bytes if window is not None else 0
            if max_pending is not None and count >= max_pending:
                return False
            if max_bytes is not None and size + len(prepared.data) > max_bytes:
                return False
            self._enqueue(address, prepared, time.monotonic())
        return True

    # Enfileira a distribuição atomicamente e reutiliza o modelo por QoS.
    def send_many(self, kind: EventKind, recipients: Iterable[tuple[Endpoint, int]], topic: str, publication_id: int, payload: bytes) -> None:
        prepared_by_qos: dict[int, PreparedEvent] = {}
        deliveries = []
        for address, qos in recipients:
            prepared = prepared_by_qos.get(qos)
            if prepared is None:
                prepared = prepare_event(kind, topic, publication_id, qos, payload)
                prepared_by_qos[qos] = prepared
            deliveries.append((address, prepared))
        with self._changed:
            if self._closed.is_set():
                raise ConnectionError("EventCast socket is closed")
            now = time.monotonic()
            for address, prepared in deliveries:
                self._enqueue(address, prepared, now)

    # Marca a receção após tratar os dados e envia ou agenda o ACK.
    def acknowledge(self, message: EventMessage, address: Endpoint) -> None:
        if message.kind == EventKind.ACK or message.transmission_id < 1:
            raise ProtocolError("Only data transmissions can be acknowledged")
        with self._changed:
            inbox = self._receive_windows.get(address)
            if inbox is None:
                inbox = ReceiveWindow()
                self._receive_windows[address] = inbox
            distance = message.transmission_id - inbox.cumulative - 1
            had_gap = bool(inbox.mask)
            repeated = inbox.contains(message.transmission_id)
            if 0 <= distance < WINDOW_SIZE:
                inbox.mask |= 1 << distance
                while inbox.mask & 1:
                    inbox.cumulative += 1
                    inbox.mask >>= 1
            inbox.unconfirmed_receipts += 1
            if self._closed.is_set() or repeated or had_gap or distance != 0 or inbox.unconfirmed_receipts >= ACK_EVERY:
                self._send_ack(address, inbox)
                window = self._send_windows.get(address)
                if window is None or not window.pending_count:
                    self._deadlines.cancel(address)
            elif inbox.ack_due_at is None:
                inbox.ack_due_at = time.monotonic() + ACK_DELAY
                self._schedule(address, inbox.ack_due_at)

    # Verifica uma aceitação anterior sem avançar a janela de receção.
    def received(self, address: Endpoint, sequence: int) -> bool:
        with self._lock:
            inbox = self._receive_windows.get(address)
            return inbox is not None and inbox.contains(sequence)

    # Envia o ACK cumulativo e seletivo atual e cancela o respetivo prazo.
    def _send_ack(self, address: Endpoint, inbox: ReceiveWindow) -> None:
        ack = encode_event(EventMessage(EventKind.ACK, inbox.cumulative, ack_mask=inbox.mask))
        self._send_datagram(ack, address)
        inbox.unconfirmed_receipts = 0
        inbox.ack_due_at = None

    # Descarta o estado da sessão ou filtra os dados ainda em fila após cancelamento.
    def discard(self, address: Endpoint, keep: Callable[[EventMessage], bool] | None = None) -> None:
        with self._changed:
            window = self._send_windows.get(address)
            if keep is None:
                self._receive_windows.pop(address, None)
                self._deadlines.cancel(address)
                if window is not None:
                    self._pending_count -= window.pending_count
                    del self._send_windows[address]
            elif window is not None:
                self._pending_count -= window.discard_queued(keep)
                self._schedule(address, time.monotonic())
            if not self._pending_count:
                self._drained.set()
            self._changed.notify_all()

    # Remove um destino com dados pendentes sem progresso recente de ACKs.
    def expire(self, address: Endpoint, seconds: float) -> bool:
        with self._changed:
            window = self._send_windows.get(address)
            if window is None or window.last_progress is None or time.monotonic() - window.last_progress < seconds:
                return False
            self.discard(address)
            return True

    # Espera pelo fim dos envios, pelo fecho da sessão ou pelo prazo de drain.
    def drain(self, seconds: float, closed: threading.Event | None = None) -> None:
        deadline = time.monotonic() + seconds
        while not self._drained.is_set() and not self._runtime.stopping():
            if closed is not None and closed.is_set():
                return
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return
            self._drained.wait(min(POLL_INTERVAL, remaining))

    # Para as threads, envia os ACKs agendados e liberta o socket.
    def close(self) -> None:
        with self._changed:
            self._closed.set()
            self._changed.notify_all()
        for thread in (self._sender_thread, self._receiver_thread):
            if thread is not None and thread is not threading.current_thread():
                thread.join()
        with self._lock:
            for address, inbox in self._receive_windows.items():
                if inbox.ack_due_at is not None:
                    self._send_ack(address, inbox)
            self._socket.close()
            self._send_windows.clear()
            self._receive_windows.clear()
            self._deadlines.clear()
            self._pending_count = 0
            self._drained.set()
