# Geração à taxa configurada e escoamento dos envios pendentes.

import threading
import time

from ..common.config import PublishFlow, PublisherConfig
from ..protocols.eventcast.transport import EventCast
from ..protocols.eventcast.messages import EventKind
from ..common.logger import Logger
from ..protocols.subcontrol.messages import Operation, Role
from ..protocols.errors import ProtocolError
from ..common.runtime import POLL_INTERVAL, Runtime
from ..protocols.subcontrol.session import SubControl, connect


# Gera publicações independentemente do congestionamento e das retransmissões.
class Publisher:
    # Inicializa o publicador e o contador partilhado de IDs de publicação.
    def __init__(self, identifier: str, config: PublisherConfig, runtime: Runtime):
        self.identifier = identifier
        self.config = config
        self.runtime = runtime
        self._id_lock = threading.Lock()
        self._next_publication_id = 1

    # Abre a sessão, executa os fluxos e espera pelos ACKs pendentes antes de fechar.
    def run(self, started: float) -> None:
        logger = Logger(self.config.log, self.identifier)
        events = EventCast(runtime=self.runtime)
        control: SubControl | None = None
        workers: list[threading.Thread] = []
        try:
            control = connect(
                self.identifier, Role.PUBLISHER, events.port, self.config.broker_control, self.runtime,
            )
            opened = time.monotonic()
            events.start()
            self._register_flows(control)
            first_publication = max(time.monotonic(), opened + self.config.start_after)

            for index, flow in enumerate(self.config.publish):
                workers.append(self.runtime.start_thread(
                    f"publisher-flow-{index}", lambda flow=flow: self._publish_flow(flow, first_publication, control, events, logger),
                ))
            for worker in workers:
                while worker.is_alive() and not self.runtime.stopping() and not control.closed.is_set():
                    worker.join(POLL_INTERVAL)
            if not self.runtime.stopping() and not control.closed.is_set():
                events.drain(self.config.drain, control.closed)
        finally:
            self.runtime.stop.set()
            for worker in workers:
                worker.join()
            if control is not None:
                control.close()
            events.close()
            logger.close()

    # Regista cada tópico uma vez e exige o mesmo QoS nos seus fluxos.
    def _register_flows(self, control: SubControl) -> None:
        registered: dict[str, int] = {}
        for flow in self.config.publish:
            previous_qos = registered.get(flow.topic)
            if previous_qos is not None:
                if previous_qos != flow.qos:
                    raise ValueError("Flows for the same topic must use the same QoS")
                continue
            control.request(Operation.REGISTER, flow.topic, qos=flow.qos)
            registered[flow.topic] = flow.qos

    # Gera e regista publicações segundo a quantidade e a taxa do fluxo.
    def _publish_flow(self, flow: PublishFlow, first_publication: float, control: SubControl, events: EventCast, logger: Logger) -> None:
        for index in range(flow.count):
            if not self.runtime.wait_until(first_publication + index / flow.rate, control.closed):
                return
            with self._id_lock:
                publication_id = self._next_publication_id
                if publication_id >= 2 ** 32:
                    raise ProtocolError("Publication ID exhausted")
                self._next_publication_id += 1
            payload = f"value={publication_id}".encode("utf-8")
            logger.write(flow.topic, publication_id)
            events.send(EventKind.PUBLISH, control.remote_udp, flow.topic, publication_id, flow.qos, payload)
