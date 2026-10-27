import threading
import time

from .common.Config import Endpoint, PublishFlow, PublisherConfig
from .common.EventCast import EventCast, EventKind, EventMessage
from .common.Logger import Logger
from .common.Messages import Operation, ProtocolError, Role
from .common.Runtime import POLL_INTERVAL, Runtime
from .common.SubControl import SubControl, connect


class Publisher:
    def __init__(self, identifier: str, config: PublisherConfig, runtime: Runtime):
        self.identifier = identifier
        self.config = config
        self.runtime = runtime
        self.message_lock = threading.Lock()
        self.next_message_id = 1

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
            events.start(self._on_event)
            registered: dict[str, int] = {}
            for flow in self.config.publish:
                if flow.topic in registered:
                    if registered[flow.topic] != flow.qos:
                        raise ValueError("Flows for the same topic must use the same QoS")
                    continue
                control.request(Operation.REGISTER, flow.topic, qos=flow.qos)
                registered[flow.topic] = flow.qos
            first_publication = max(time.monotonic(), opened + self.config.start_after)

            def publish_flow(flow: PublishFlow) -> None:
                for index in range(flow.count):
                    if not self.runtime.wait_until(first_publication + index / flow.rate, control.closed):
                        return
                    with self.message_lock:
                        message_id = self.next_message_id
                        if message_id >= 2 ** 32:
                            raise ProtocolError("Publication ID exhausted")
                        self.next_message_id += 1
                    payload = f"value={message_id}".encode("utf-8")
                    logger.write(flow.topic, message_id)
                    events.send(
                        EventKind.PUBLISH, control.remote_udp, flow.topic, message_id, flow.qos, payload,
                    )

            for index, flow in enumerate(self.config.publish):
                workers.append(self.runtime.start_thread(
                    f"publisher-flow-{index}", lambda flow=flow: publish_flow(flow),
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

    def _on_event(self, message: EventMessage, address: Endpoint) -> None:
        pass
