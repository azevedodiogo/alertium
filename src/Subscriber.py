import threading

from .common.Config import Endpoint, SubscriberConfig
from .common.EventCast import EventCast, EventKind, EventMessage
from .common.Logger import Logger
from .common.Messages import Operation, Role, matches_filter
from .common.Runtime import Runtime
from .common.SubControl import SessionState, SubControl, connect


class Subscriber:
    def __init__(self, identifier: str, config: SubscriberConfig, runtime: Runtime):
        self.identifier = identifier
        self.config = config
        self.runtime = runtime
        self.lock = threading.RLock()
        self.filters: dict[str, int] = {}
        self.delivered: set[tuple[str, int]] = set()
        self.control: SubControl | None = None

    def run(self, started: float) -> None:
        logger = Logger(self.config.log, self.identifier)
        events = EventCast(runtime=self.runtime)
        try:
            self.control = connect(
                self.identifier, Role.SUBSCRIBER, events.port, self.config.broker_control, self.runtime,
            )

            def receive(message: EventMessage, address: Endpoint) -> None:
                if (message.kind != EventKind.DELIVER or address != self.control.remote_udp
                        or self.control.state != SessionState.OPEN):
                    return
                self._record_delivery(message, logger)
                events.acknowledge(message, address)

            events.start(receive)
            initial: dict[str, int] = {}
            for subscription in self.config.subscribe:
                initial[subscription.topic_filter] = max(
                    initial.get(subscription.topic_filter, 1), subscription.qos,
                )
            for topic_filter, qos in initial.items():
                with self.lock:
                    self.filters[topic_filter] = qos
                self.control.request(Operation.SUBSCRIBE, topic_filter, qos=qos)
            for action in sorted(self.config.actions, key=lambda item: item.seconds):
                if not self.runtime.wait_until(started + action.seconds, self.control.closed):
                    return
                with self.lock:
                    if action.operation == Operation.SUBSCRIBE:
                        self.filters[action.topic_filter] = max(self.filters.get(action.topic_filter, 1), action.qos)
                    else:
                        self.filters.pop(action.topic_filter, None)
                self.control.request(action.operation, action.topic_filter, qos=action.qos)
            self.runtime.wait_until(None, self.control.closed)
        finally:
            self.runtime.stop.set()
            if self.control is not None:
                self.control.close()
            events.close()
            logger.close()

    def _record_delivery(self, message: EventMessage, logger: Logger) -> bool:
        with self.lock:
            if not any(matches_filter(topic_filter, message.topic) for topic_filter in self.filters):
                return False
            # G1 never consults or updates the duplicate-detection state.
            if message.qos == 2:
                key = message.topic, message.message_id
                if key in self.delivered:
                    return False
            # Logger.write() flushes before the publication is marked as delivered.
            logger.write(message.topic, message.message_id)
            if message.qos == 2:
                self.delivered.add(key)
            return True
