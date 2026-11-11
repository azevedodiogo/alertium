import socket
import threading

from .common.Config import BrokerConfig, Endpoint
from .common.EventCast import EventCast, EventKind, EventMessage
from .common.Messages import (
    ControlMessage, Operation, Reason, Role, matches_filter, valid_filter, valid_topic,
)
from .common.SubControl import SessionState, SubControl
from .common.Runtime import POLL_INTERVAL, Runtime


class Broker:
    def __init__(self, identifier: str, config: BrokerConfig, runtime: Runtime):
        if config.peers:
            raise ValueError("Peer connections belong to phase 4")
        self.identifier = identifier
        self.runtime = runtime
        self.lock = threading.RLock()
        self.config = config
        self.events = EventCast((config.bind, config.data_port), runtime)
        self.connections: set[SubControl] = set()
        self.identities: dict[str, SubControl] = {}
        self.endpoints: dict[Endpoint, SubControl] = {}
        self.flows: dict[SubControl, dict[str, int]] = {}
        self.subscriptions: dict[SubControl, dict[str, int]] = {}
        self.topic_owners: dict[str, SubControl] = {}

    def run(self, started: float) -> None:
        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.settimeout(0.1)
        accept_thread: threading.Thread | None = None
        eviction_thread: threading.Thread | None = None
        try:
            listener.bind((self.config.bind, self.config.control_port))
            listener.listen()
            self.events.start(self._on_event)
            accept_thread = self.runtime.start_thread("broker-accept", lambda: self._accept_loop(listener))
            eviction_thread = self.runtime.start_thread("broker-eviction", self._eviction_loop)
            self.runtime.wait_until(None)
        finally:
            self.runtime.stop.set()
            listener.close()
            if accept_thread is not None:
                accept_thread.join()
            if eviction_thread is not None:
                eviction_thread.join()
            with self.lock:
                connections = list(self.connections)
            # Close sessions concurrently so shutdown is bounded independently of client count.
            closers = [
                self.runtime.start_thread(f"close-{index}", connection.close)
                for index, connection in enumerate(connections)
            ]
            for thread in closers:
                thread.join()
            self.events.close()

    def _eviction_loop(self) -> None:
        while not self.runtime.stopping():
            with self.lock:
                for subscriber in list(self.subscriptions):
                    if subscriber.state == SessionState.OPEN and subscriber.remote_udp is not None:
                        if self.events.expire(subscriber.remote_udp, self.config.evict_after):
                            # Eviction is immediate: no CLOSE handshake with a stalled client.
                            subscriber.abort()
            self.runtime.wait(POLL_INTERVAL)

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
                self._on_request, self._on_closed, self.runtime,
            )
            with self.lock:
                self.connections.add(control)
            control.start()

    def _on_request(self, control: SubControl, message: ControlMessage) -> ControlMessage:
        with self.lock:
            if control.closed.is_set():
                return control.response(message, Reason.INVALID_STATE)
            return self._apply_request(control, message)

    def _apply_request(self, control: SubControl, message: ControlMessage) -> ControlMessage:
        operation = message.operation
        if operation == Operation.OPEN:
            if message.sender == Role.BROKER:
                return control.response(message, Reason.UNSUPPORTED)
            if message.text in self.identities or message.text == self.identifier:
                return control.response(message, Reason.DUPLICATE_ID)
            address = control.socket.getpeername()[0], message.udp_port
            if address in self.endpoints:
                return control.response(message, Reason.INVALID_FIELD)
            self.identities[message.text] = control
            self.endpoints[address] = control
            if message.sender == Role.PUBLISHER:
                self.flows[control] = {}
            else:
                self.subscriptions[control] = {}
            return control.response(message)

        if operation in (Operation.REGISTER, Operation.UNREGISTER):
            if control.remote_role != Role.PUBLISHER:
                return control.response(message, Reason.INVALID_ROLE)
            if not valid_topic(message.text) or message.qos not in (1, 2):
                return control.response(message, Reason.INVALID_FIELD)
            flows = self.flows[control]
            if operation == Operation.REGISTER:
                owner = self.topic_owners.get(message.text)
                if owner is not None and owner is not control:
                    return control.response(message, Reason.TOPIC_IN_USE)
                if message.text in flows and flows[message.text] != message.qos:
                    return control.response(message, Reason.INVALID_FIELD)
                flows[message.text] = message.qos
                self.topic_owners[message.text] = control
            else:
                flows.pop(message.text, None)
                if self.topic_owners.get(message.text) is control:
                    del self.topic_owners[message.text]
            return control.response(message)

        if operation in (Operation.SUBSCRIBE, Operation.UNSUBSCRIBE):
            if control.remote_role != Role.SUBSCRIBER:
                return control.response(message, Reason.INVALID_ROLE)
            if not valid_filter(message.text) or message.qos not in (1, 2):
                return control.response(message, Reason.INVALID_FIELD)
            filters = self.subscriptions[control]
            if operation == Operation.SUBSCRIBE:
                filters[message.text] = max(filters.get(message.text, 1), message.qos)
            else:
                filters.pop(message.text, None)
                if control.remote_udp is not None:
                    self.events.discard(control.remote_udp, lambda event: any(
                        matches_filter(topic_filter, event.topic) for topic_filter in filters
                    ))
            return control.response(message)
        return control.response(message, Reason.UNSUPPORTED)

    def _on_closed(self, control: SubControl) -> None:
        with self.lock:
            self.connections.discard(control)
            if self.identities.get(control.remote_id) is control:
                del self.identities[control.remote_id]
            if self.endpoints.get(control.remote_udp) is control:
                del self.endpoints[control.remote_udp]
            for topic in self.flows.pop(control, {}):
                if self.topic_owners.get(topic) is control:
                    del self.topic_owners[topic]
            self.subscriptions.pop(control, None)
            if control.remote_udp is not None:
                self.events.discard(control.remote_udp)

    def _on_event(self, message: EventMessage, address: Endpoint) -> None:
        with self.lock:
            publisher = self.endpoints.get(address)
            if message.kind != EventKind.PUBLISH or publisher is None or publisher.state != SessionState.OPEN:
                return
            publication_qos = self.flows.get(publisher, {}).get(message.topic)
            if publication_qos is None:
                return
            for subscriber, filters in self.subscriptions.items():
                if subscriber.state != SessionState.OPEN or subscriber.remote_udp is None:
                    continue
                matching = [
                    qos for topic_filter, qos in filters.items()
                    if matches_filter(topic_filter, message.topic)
                ]
                if matching:
                    # Enqueue under the routing lock; a separate thread performs wire sends.
                    self.events.send(EventKind.DELIVER, subscriber.remote_udp, message.topic, message.message_id, min(publication_qos, max(matching)), message.payload)
        # Acknowledge only after every local delivery has been accepted into its queue.
        self.events.acknowledge(message, address)
