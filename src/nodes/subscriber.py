# Ações de subscrição e registo de entregas com eliminação de duplicados em G2.

from functools import partial
import threading

from ..common.config import Endpoint, SubscriberConfig
from ..protocols.eventcast.transport import EventCast
from ..protocols.eventcast.messages import EventKind, EventMessage
from ..common.logger import Logger
from ..protocols.subcontrol.messages import Operation, Role
from ..common.topics import matching_qos
from ..common.runtime import Runtime
from ..protocols.subcontrol.session import SessionState, SubControl, connect


# Gere os filtros e regista entregas com eliminação de duplicados em G2.
class Subscriber:
    # Inicializa os filtros, o histórico de entregas e a sessão.
    def __init__(self, identifier: str, config: SubscriberConfig, runtime: Runtime):
        self.identifier = identifier
        self.config = config
        self.runtime = runtime
        self._lock = threading.RLock()
        self._filters: dict[str, int] = {}
        self._delivered_publications: set[tuple[str, int]] = set()
        self._control: SubControl | None = None

    # Abre a sessão, aplica as subscrições e recebe entregas até à paragem.
    def run(self, started: float) -> None:
        logger = Logger(self.config.log, self.identifier)
        events = EventCast(runtime=self.runtime)
        try:
            self._control = connect(
                self.identifier, Role.SUBSCRIBER, events.port, self.config.broker_control, self.runtime,
            )

            events.start(partial(self._receive_delivery, events, logger))
            self._subscribe_initial()
            self._apply_actions(started)
            self.runtime.wait_until(None, self._control.closed)
        finally:
            self.runtime.stop.set()
            if self._control is not None:
                self._control.close()
            events.close()
            logger.close()

    # Instala os filtros iniciais com o maior QoS configurado para cada um.
    def _subscribe_initial(self) -> None:
        initial: dict[str, int] = {}
        for subscription in self.config.subscribe:
            initial[subscription.topic_filter] = max(
                initial.get(subscription.topic_filter, 1), subscription.qos,
            )
        for topic_filter, qos in initial.items():
            with self._lock:
                self._filters[topic_filter] = qos
            self._control.request(Operation.SUBSCRIBE, topic_filter, qos=qos)

    # Executa as alterações agendadas a partir do arranque do processo.
    def _apply_actions(self, started: float) -> None:
        for action in sorted(self.config.actions, key=lambda item: item.seconds):
            if not self.runtime.wait_until(started + action.seconds, self._control.closed):
                return
            with self._lock:
                if action.operation == Operation.SUBSCRIBE:
                    self._filters[action.topic_filter] = max(self._filters.get(action.topic_filter, 1), action.qos)
                else:
                    self._filters.pop(action.topic_filter, None)
            self._control.request(action.operation, action.topic_filter, qos=action.qos)

    # Valida a origem da entrega, trata-a e confirma a transmissão.
    def _receive_delivery(self, events: EventCast, logger: Logger, message: EventMessage, address: Endpoint) -> None:
        control = self._control
        if message.kind != EventKind.DELIVER or control is None or address != control.remote_udp or control.state != SessionState.OPEN:
            return
        self._record_delivery(message, logger)
        events.acknowledge(message, address)

    # Regista uma entrega que corresponda aos filtros e suprime repetições em G2.
    def _record_delivery(self, message: EventMessage, logger: Logger) -> bool:
        with self._lock:
            if not matching_qos(self._filters, message.topic):
                return False
            # Em G1, o histórico de duplicados fica intocado.
            if message.qos == 2:
                key = message.topic, message.publication_id
                if key in self._delivered_publications:
                    return False
            # Logger.write() descarrega a linha antes de a publicação ser marcada como entregue.
            logger.write(message.topic, message.publication_id)
            if message.qos == 2:
                self._delivered_publications.add(key)
            return True
