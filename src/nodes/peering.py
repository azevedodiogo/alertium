# Sessões entre brokers, agregação de interesses e encaminhamento seletivo.

from collections import OrderedDict
from dataclasses import dataclass, field
from ipaddress import IPv4Address
import threading

from ..common.config import Endpoint
from ..common.runtime import Runtime
from ..common.topic_ids import TopicDictionary, TopicIds
from ..protocols.errors import ProtocolError
from ..protocols.eventcast.messages import EventKind, prepare_event
from ..protocols.eventcast.transport import EventCast
from ..protocols.subcontrol.messages import ControlMessage, Operation, Reason
from ..protocols.subcontrol.peer_messages import apply_update, encode_definition, encode_filter
from ..protocols.subcontrol.session import SessionState, SubControl
from .peer_routes import PeerRoutes


PEER_ACK_TIMEOUT = 10.0
PEER_MAX_PENDING = 8192
PEER_MAX_BYTES = 32 * 1024 * 1024
TOPIC_WARMUP_FORWARDS = 4
MAX_RECENT_TOPICS = 256


# Elege o iniciador pela ordem numérica do IP e da porta TCP.
def initiates(local: Endpoint, remote: Endpoint) -> bool:
    return (IPv4Address(local[0]), local[1]) < (IPv4Address(remote[0]), remote[1])


# Guarda a sessão de controlo, anúncios e dicionários de um vizinho.
@dataclass(slots=True)
class PeerLink:
    endpoint: Endpoint
    control: SubControl
    active: bool = False
    dirty: dict[str, None] = field(default_factory=dict)
    advertised: dict[str, int] = field(default_factory=dict)
    wake: threading.Event = field(default_factory=threading.Event)
    inbound: TopicDictionary = field(default_factory=TopicDictionary)
    outbound: TopicDictionary = field(default_factory=TopicDictionary)
    recent_topics: OrderedDict[str, int] = field(default_factory=OrderedDict)
    definitions: dict[str, None] = field(default_factory=dict)

    # Agenda a declaração de um tópico quando há reencaminhamentos suficientes.
    def note_text_forward(self, topic: str) -> None:
        count = self.recent_topics.get(topic, 0)
        if count < TOPIC_WARMUP_FORWARDS:
            count += 1
            self.recent_topics[topic] = count
            if count == TOPIC_WARMUP_FORWARDS and len(self.definitions) < MAX_RECENT_TOPICS:
                self.definitions[topic] = None
                self.wake.set()
        self.recent_topics.move_to_end(topic)
        if len(self.recent_topics) > MAX_RECENT_TOPICS:
            self.recent_topics.popitem(last=False)


# Descreve um pedido a um vizinho e o estado a instalar após sucesso.
@dataclass(frozen=True, slots=True)
class PeerRequest:
    operation: Operation
    body: bytes
    qos: int = 1
    topic_filter: str | None = None
    definition: tuple[str, TopicIds] | None = None


# Gere sessões e alterações de rotas partilhadas pelo broker e pelas threads dos vizinhos.
class Peering:
    # Regista os vizinhos configurados e inicializa os índices de rotas e sessões.
    def __init__(self, endpoints: tuple[Endpoint, ...], events: EventCast, runtime: Runtime, lock):
        self.neighbors = frozenset(endpoints)
        self._events = events
        self._runtime = runtime
        self._lock = lock
        self._routes = PeerRoutes()
        self._links: dict[Endpoint, PeerLink] = {}
        self._sessions: dict[SubControl, PeerLink] = {}
        self._opened: set[Endpoint] = set()

    # Verifica se o endereço configurado pode abrir a sua primeira sessão.
    def can_attach(self, endpoint: Endpoint) -> bool:
        return endpoint in self.neighbors and endpoint not in self._links and endpoint not in self._opened

    # Associa a sessão de controlo aceite ao endereço configurado.
    def attach(self, endpoint: Endpoint, control: SubControl) -> None:
        link = PeerLink(endpoint, control)
        self._links[endpoint] = link
        self._sessions[control] = link

    # Ativa a ligação, agenda anúncios dos interesses existentes e inicia a thread de controlo.
    def opened(self, control: SubControl) -> None:
        link = self._sessions.get(control)
        if link is None or control.closed.is_set():
            return
        link.active = True
        self._opened.add(link.endpoint)
        link.dirty.update(dict.fromkeys(self._routes.filters()))
        link.wake.set()
        self._runtime.start_thread(f"peer-control-{link.endpoint}", lambda: self._control_loop(link))

    # Verifica se o endereço já estabeleceu uma sessão neste ensaio.
    def has_opened(self, endpoint: Endpoint) -> bool:
        return endpoint in self._opened

    # Procura o vizinho ativo associado à sessão de controlo.
    def link(self, control: SubControl) -> PeerLink | None:
        link = self._sessions.get(control)
        return link if link is not None and link.active else None

    # Remove o vizinho e propaga a retirada das rotas aprendidas através dele.
    def closed(self, control: SubControl) -> None:
        link = self._sessions.pop(control, None)
        if link is not None:
            del self._links[link.endpoint]
            link.wake.set()
            for topic_filter in self._routes.remove(link.endpoint):
                self._mark_dirty(topic_filter, link.endpoint)

    # Atualiza o interesse local agregado de um filtro.
    def local_interest(self, topic_filter: str, qos: int) -> None:
        if self.neighbors and self._routes.update(None, topic_filter, qos):
            self._mark_dirty(topic_filter, None)

    # Aplica uma declaração de IDs ou atualiza o interesse anunciado pelo vizinho.
    def update(self, control: SubControl, message: ControlMessage) -> Reason | None:
        link = self.link(control)
        if link is None:
            return Reason.INVALID_ROLE
        try:
            topic_filter = apply_update(
                message.peer_data, link.inbound, withdraw=message.operation == Operation.WITHDRAW,
            )
        except ProtocolError:
            return Reason.INVALID_FIELD
        if topic_filter is None:
            return None
        qos = message.qos if message.operation == Operation.ANNOUNCE else 0
        if self._routes.update(link.endpoint, topic_filter, qos):
            self._mark_dirty(topic_filter, link.endpoint)
            if not qos:
                self._events.discard(
                    control.remote_udp, lambda event: self._routes.interested(link.endpoint, event.topic),
                )
        return None

    # Agenda a alteração de um filtro nas ligações ativas fora da sua origem.
    def _mark_dirty(self, topic_filter: str, source: Endpoint | None) -> None:
        for endpoint, link in self._links.items():
            if endpoint != source and link.active:
                link.dirty[topic_filter] = None
                link.wake.set()

    # Seleciona uma alteração de interesse ou uma declaração de tópico pendente.
    def _next_request(self, link: PeerLink) -> PeerRequest | None:
        while link.dirty:
            topic_filter = next(iter(link.dirty))
            del link.dirty[topic_filter]
            qos = self._routes.advertised_to(link.endpoint, topic_filter)
            if qos == link.advertised.get(topic_filter, 0):
                continue
            name = topic_filter.removesuffix("/*")
            ids = link.outbound.ids_for(name)
            if qos and ids is None:
                proposal = link.outbound.propose(name)
                if proposal is not None:
                    body = encode_definition(topic_filter, proposal, announce=True)
                    if body is not None:
                        return PeerRequest(Operation.ANNOUNCE, body, qos, topic_filter, (name, proposal))
            operation = Operation.ANNOUNCE if qos else Operation.WITHDRAW
            return PeerRequest(operation, encode_filter(topic_filter, ids), qos, topic_filter)
        while link.definitions:
            name = next(iter(link.definitions))
            del link.definitions[name]
            if link.outbound.ids_for(name) is not None:
                continue
            ids = link.outbound.propose(name)
            if ids is not None:
                body = encode_definition(name, ids)
                if body is not None:
                    return PeerRequest(Operation.ANNOUNCE, body, definition=(name, ids))
        return None

    # Envia pedidos a vizinhos e espera pelas respostas fora do bloqueio do broker.
    def _control_loop(self, link: PeerLink) -> None:
        control = link.control
        try:
            while not self._runtime.stopping():
                with self._lock:
                    if control.closed.is_set():
                        return
                    request = self._next_request(link)
                    if request is None:
                        link.wake.clear()
                if request is None:
                    link.wake.wait()
                    continue
                control.request(request.operation, qos=request.qos or 1, peer_data=request.body)
                with self._lock:
                    if request.definition is not None:
                        link.outbound.install(*request.definition)
                    # Uma alteração durante o pedido volta a marcar o mesmo filtro para atualização.
                    if request.topic_filter is not None:
                        if request.qos:
                            link.advertised[request.topic_filter] = request.qos
                        else:
                            link.advertised.pop(request.topic_filter, None)
        except (OSError, ProtocolError):
            control.abort()

    # Enfileira um FORWARD por vizinho interessado e usa IDs já confirmados quando disponíveis.
    def forward(self, topic: str, publication_id: int, qos: int, payload: bytes, ingress: Endpoint | None) -> None:
        text = None
        for endpoint in self._routes.next_hops(topic, ingress):
            link = self._links.get(endpoint)
            if link is None or link.control.state != SessionState.OPEN:
                continue
            ids = link.outbound.ids_for(topic)
            if ids is not None:
                prepared = prepare_event(EventKind.FORWARD, topic, publication_id, qos, payload, topic_ids=ids)
            else:
                if text is None:
                    text = prepare_event(EventKind.FORWARD, topic, publication_id, qos, payload)
                prepared = text
            if not self._events.enqueue(link.control.remote_udp, prepared, max_pending=PEER_MAX_PENDING, max_bytes=PEER_MAX_BYTES):
                # Fecha apenas a ligação saturada, com a mesma limpeza de uma falha de ACK.
                link.control.abort()
            elif ids is None:
                link.note_text_forward(topic)

    # Fecha ligações com reencaminhamentos pendentes sem progresso de ACKs.
    def expire(self) -> None:
        for link in tuple(self._links.values()):
            control = link.control
            if link.active and control.state == SessionState.OPEN and self._events.expire(control.remote_udp, PEER_ACK_TIMEOUT):
                control.abort()
