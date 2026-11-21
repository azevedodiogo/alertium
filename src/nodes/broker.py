# Sessões do broker, titularidade dos tópicos e distribuição seletiva.

import socket
import threading

from ..common.config import BrokerConfig, Endpoint
from ..protocols.errors import ProtocolError
from ..protocols.eventcast.transport import EventCast
from ..protocols.eventcast.messages import EventKind, EventMessage
from ..protocols.subcontrol.messages import ControlMessage, Operation, Reason, Role
from ..common.topics import SubscriptionIndex, valid_filter, valid_topic
from ..protocols.subcontrol.session import RequestRejected, SessionState, SubControl, connect
from ..common.runtime import POLL_INTERVAL, Runtime
from .peering import Peering, initiates


# Coordena sessões, registos e distribuição de entregas sob o bloqueio do broker.
class Broker:
    # Inicializa o transporte UDP, a gestão de vizinhos e os índices de sessões.
    def __init__(self, identifier: str, config: BrokerConfig, runtime: Runtime):
        self.identifier = identifier
        self.runtime = runtime
        self._lock = threading.RLock()
        self.config = config
        self._events = EventCast((config.bind, config.data_port), runtime)
        self._peering = Peering(config.peers, self._events, runtime, self._lock)
        self._sessions: set[SubControl] = set()
        self._sessions_by_id: dict[str, SubControl] = {}
        self._sessions_by_endpoint: dict[Endpoint, SubControl] = {}
        self._registrations: dict[SubControl, dict[str, int]] = {}
        self._subscriptions = SubscriptionIndex[SubControl]()
        self._topic_owners: dict[str, SubControl] = {}

    # Mantém a escuta, as ligações a vizinhos e a expulsão até à paragem.
    def run(self, _started: float) -> None:
        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.settimeout(0.1)
        accept_thread: threading.Thread | None = None
        eviction_thread: threading.Thread | None = None
        connectors: list[threading.Thread] = []
        try:
            listener.bind((self.config.bind, self.config.control_port))
            listener.listen()
            self._events.start(self._on_event)
            accept_thread = self.runtime.start_thread("broker-accept", lambda: self._accept_loop(listener))
            eviction_thread = self.runtime.start_thread("broker-eviction", self._eviction_loop)
            for endpoint in self._peering.neighbors:
                connectors.append(self.runtime.start_thread(
                    f"peer-connect-{endpoint}", lambda endpoint=endpoint: self._connect_peer(endpoint),
                ))
            self.runtime.wait_until(None)
        finally:
            self.runtime.stop.set()
            listener.close()
            if accept_thread is not None:
                accept_thread.join()
            if eviction_thread is not None:
                eviction_thread.join()
            for thread in connectors:
                thread.join()
            with self._lock:
                connections = list(self._sessions)
            # Fecha as sessões em paralelo para limitar o tempo de paragem.
            closers = [
                self.runtime.start_thread(f"close-{index}", connection.close)
                for index, connection in enumerate(connections)
            ]
            for thread in closers:
                thread.join()
            self._events.close()

    # Fecha sessões bloqueadas de subscritores ou brokers e preserva as restantes rotas.
    def _eviction_loop(self) -> None:
        while not self.runtime.stopping():
            with self._lock:
                for subscriber in self._subscriptions.subscribers():
                    if subscriber.state == SessionState.OPEN and subscriber.remote_udp is not None:
                        if self._events.expire(subscriber.remote_udp, self.config.evict_after):
                            # A expulsão fecha a sessão imediatamente, sem troca de CLOSE.
                            subscriber.abort()
                self._peering.expire()
            self.runtime.wait(POLL_INTERVAL)

    # Aceita ligações TCP e inicia um leitor SubControl por sessão.
    def _accept_loop(self, listener: socket.socket) -> None:
        while not self.runtime.stopping():
            try:
                connection, _ = listener.accept()
            except socket.timeout:
                continue
            except OSError:
                if self.runtime.stopping():
                    return
                raise
            if self.runtime.stopping():
                connection.close()
                return
            control = SubControl(
                connection, self.identifier, Role.BROKER, self.config.data_port,
                self._on_request, self._on_closed, self.runtime, on_open=self._on_open,
            )
            with self._lock:
                self._sessions.add(control)
            control.start()

    # Escolhe o IP usado para ligar a um vizinho configurado.
    def _source_ip(self, endpoint: Endpoint) -> str:
        if self.config.bind != "0.0.0.0":
            return self.config.bind
        # O connect em UDP escolhe o IP de origem da rota sem enviar um pacote.
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
            probe.connect(endpoint)
            return probe.getsockname()[0]

    # Tenta abrir a sessão se este endereço for eleito para a iniciar.
    def _connect_peer(self, endpoint: Endpoint) -> None:
        while not self.runtime.stopping():
            with self._lock:
                if self._peering.has_opened(endpoint):
                    return
            try:
                source = self._source_ip(endpoint)
                if not initiates((source, self.config.control_port), endpoint):
                    return
                connect(
                    self.identifier, Role.BROKER, self.config.data_port, endpoint, self.runtime,
                    source_ip=source, listen_port=self.config.control_port, connect_budget=1.0,
                    on_request=self._on_request, on_closed=self._on_closed,
                    on_open=lambda control: self._on_open(control, endpoint),
                )
                return
            except (InterruptedError, RequestRejected):
                return
            except (OSError, ProtocolError):
                self.runtime.wait(0.1)

    # Ativa o vizinho após um OPEN aceite em qualquer sentido.
    def _on_open(self, control: SubControl, endpoint: Endpoint | None = None) -> None:
        with self._lock:
            if self.runtime.stopping() or control.closed.is_set():
                control.abort()
                return
            if endpoint is not None:
                if not self._peering.can_attach(endpoint) or self._claim_session(control):
                    raise ProtocolError("Unexpected outgoing broker session")
                self._peering.attach(endpoint, control)
            self._peering.opened(control)

    # Verifica a sessão e aplica o pedido sob o bloqueio do broker.
    def _on_request(self, control: SubControl, message: ControlMessage) -> ControlMessage:
        with self._lock:
            if control.closed.is_set():
                return control.response(message, Reason.INVALID_STATE)
            return self._apply_request(control, message)

    # Encaminha o pedido para o tratamento da operação correspondente.
    def _apply_request(self, control: SubControl, message: ControlMessage) -> ControlMessage:
        if message.operation == Operation.OPEN:
            return self._open_session(control, message)
        if message.operation in (Operation.REGISTER, Operation.UNREGISTER):
            return self._update_registration(control, message)
        if message.operation in (Operation.SUBSCRIBE, Operation.UNSUBSCRIBE):
            return self._update_subscription(control, message)
        if message.operation in (Operation.ANNOUNCE, Operation.WITHDRAW) and control.remote_role == Role.BROKER:
            return control.response(message, self._peering.update(control, message))
        return control.response(message, Reason.UNSUPPORTED)

    # Valida a sessão nova e regista-a de acordo com o seu papel.
    def _open_session(self, control: SubControl, message: ControlMessage) -> ControlMessage:
        endpoint = None
        if message.sender == Role.BROKER:
            endpoint = control.peer_ip, message.listen_port
            if not self._peering.can_attach(endpoint) or not initiates(endpoint, (control.local_ip, self.config.control_port)):
                return control.response(message, Reason.INVALID_ROLE)
        reason = self._claim_session(control)
        if reason is not None:
            return control.response(message, reason)
        if message.sender == Role.PUBLISHER:
            self._registrations[control] = {}
        elif message.sender == Role.SUBSCRIBER:
            self._subscriptions.add_subscriber(control)
        elif endpoint is not None:
            self._peering.attach(endpoint, control)
        return control.response(message)

    # Reserva o ID e o endereço UDP se ambos estiverem disponíveis.
    def _claim_session(self, control: SubControl) -> Reason | None:
        if control.remote_id in self._sessions_by_id or control.remote_id == self.identifier:
            return Reason.DUPLICATE_ID
        if control.remote_udp in self._sessions_by_endpoint:
            return Reason.INVALID_FIELD
        self._sessions.add(control)
        self._sessions_by_id[control.remote_id] = control
        self._sessions_by_endpoint[control.remote_udp] = control
        return None

    # Regista ou liberta um tópico pertencente à sessão do publicador.
    def _update_registration(self, control: SubControl, message: ControlMessage) -> ControlMessage:
        operation = message.operation
        if control.remote_role != Role.PUBLISHER:
            return control.response(message, Reason.INVALID_ROLE)
        if not valid_topic(message.text) or message.qos not in (1, 2):
            return control.response(message, Reason.INVALID_FIELD)
        flows = self._registrations[control]
        if operation == Operation.REGISTER:
            owner = self._topic_owners.get(message.text)
            if owner is not None and owner is not control:
                return control.response(message, Reason.TOPIC_IN_USE)
            if message.text in flows and flows[message.text] != message.qos:
                return control.response(message, Reason.INVALID_FIELD)
            flows[message.text] = message.qos
            self._topic_owners[message.text] = control
        else:
            flows.pop(message.text, None)
            if self._topic_owners.get(message.text) is control:
                del self._topic_owners[message.text]
        return control.response(message)

    # Atualiza o filtro e descarta entregas em fila que perderam o interesse local.
    def _update_subscription(self, control: SubControl, message: ControlMessage) -> ControlMessage:
        operation = message.operation
        if control.remote_role != Role.SUBSCRIBER:
            return control.response(message, Reason.INVALID_ROLE)
        if not valid_filter(message.text) or message.qos not in (1, 2):
            return control.response(message, Reason.INVALID_FIELD)
        if operation == Operation.SUBSCRIBE:
            self._subscriptions.subscribe(control, message.text, message.qos)
        else:
            self._subscriptions.unsubscribe(control, message.text)
            if control.remote_udp is not None:
                self._events.discard(control.remote_udp, lambda event: self._subscriptions.accepts(control, event.topic))
        self._peering.local_interest(message.text, self._subscriptions.maximum_qos(message.text))
        return control.response(message)

    # Liberta os registos, filtros, rotas e estado UDP da sessão.
    def _on_closed(self, control: SubControl) -> None:
        with self._lock:
            self._sessions.discard(control)
            if self._sessions_by_id.get(control.remote_id) is control:
                del self._sessions_by_id[control.remote_id]
            if self._sessions_by_endpoint.get(control.remote_udp) is control:
                del self._sessions_by_endpoint[control.remote_udp]
                self._events.discard(control.remote_udp)
            for topic in self._registrations.pop(control, {}):
                if self._topic_owners.get(topic) is control:
                    del self._topic_owners[topic]
            for topic_filter in self._subscriptions.discard(control):
                self._peering.local_interest(topic_filter, self._subscriptions.maximum_qos(topic_filter))
            self._peering.closed(control)

    # Devolve uma cópia das subscrições locais para diagnóstico.
    def subscription_snapshot(self) -> dict[SubControl, dict[str, int]]:
        with self._lock:
            return self._subscriptions.snapshot()

    # Aceita publicações e reencaminhamentos, enfileira as entregas e confirma a receção.
    def _on_event(self, message: EventMessage, address: Endpoint) -> None:
        with self._lock:
            source = self._sessions_by_endpoint.get(address)
            if source is None or source.state != SessionState.OPEN:
                return
            ingress = None
            topic = message.topic
            if message.kind == EventKind.PUBLISH:
                publication_qos = self._registrations.get(source, {}).get(message.topic)
                if publication_qos is None:
                    return
            elif message.kind == EventKind.FORWARD:
                link = self._peering.link(source)
                if link is None:
                    return
                if message.topic_ids:
                    try:
                        topic = link.inbound.resolve(message.topic_ids)
                    except ProtocolError:
                        return
                if self._events.received(address, message.transmission_id):
                    self._events.acknowledge(message, address)
                    return
                ingress = link.endpoint
                publication_qos = message.qos
            else:
                return
            recipients = []
            for subscriber, qos in self._subscriptions.matching(topic).items():
                if subscriber.state == SessionState.OPEN and subscriber.remote_udp is not None:
                    recipients.append((subscriber.remote_udp, min(publication_qos, qos)))
            # O encaminhamento e as alterações de filtros partilham o mesmo bloqueio.
            self._events.send_many(EventKind.DELIVER, recipients, topic, message.publication_id, message.payload)
            if self._peering.neighbors:
                self._peering.forward(topic, message.publication_id, publication_qos, message.payload, ingress)
            self._events.acknowledge(message, address)
