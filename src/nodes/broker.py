"""Broker sessions, publication ownership and indexed local fan-out."""

import socket
import threading

from ..common.config import BrokerConfig, Endpoint
from ..protocols.eventcast.transport import EventCast
from ..protocols.eventcast.messages import EventKind, EventMessage
from ..protocols.subcontrol.messages import ControlMessage, Operation, Reason, Role
from ..common.topics import SubscriptionIndex, valid_filter, valid_topic
from ..protocols.subcontrol.session import SessionState, SubControl
from ..common.runtime import POLL_INTERVAL, Runtime


class Broker:
    """Keep routing mutations and local enqueueing atomic under the broker lock."""

    def __init__(self, identifier: str, config: BrokerConfig, runtime: Runtime):
        if config.peers:
            raise ValueError("Peer connections belong to phase 4")
        self.identifier = identifier
        self.runtime = runtime
        self._lock = threading.RLock()
        self.config = config
        self._events = EventCast((config.bind, config.data_port), runtime)
        self._sessions: set[SubControl] = set()
        self._sessions_by_id: dict[str, SubControl] = {}
        self._sessions_by_endpoint: dict[Endpoint, SubControl] = {}
        self._registrations: dict[SubControl, dict[str, int]] = {}
        self._subscriptions = SubscriptionIndex[SubControl]()
        self._topic_owners: dict[str, SubControl] = {}

    def run(self, _started: float) -> None:
        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.settimeout(0.1)
        accept_thread: threading.Thread | None = None
        eviction_thread: threading.Thread | None = None
        try:
            listener.bind((self.config.bind, self.config.control_port))
            listener.listen()
            self._events.start(self._on_event)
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
            with self._lock:
                connections = list(self._sessions)
            # Close sessions concurrently so shutdown is bounded independently of client count.
            closers = [
                self.runtime.start_thread(f"close-{index}", connection.close)
                for index, connection in enumerate(connections)
            ]
            for thread in closers:
                thread.join()
            self._events.close()

    def _eviction_loop(self) -> None:
        while not self.runtime.stopping():
            with self._lock:
                for subscriber in self._subscriptions.subscribers():
                    if subscriber.state == SessionState.OPEN and subscriber.remote_udp is not None:
                        if self._events.expire(subscriber.remote_udp, self.config.evict_after):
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
            with self._lock:
                self._sessions.add(control)
            control.start()

    def _on_request(self, control: SubControl, message: ControlMessage) -> ControlMessage:
        with self._lock:
            if control.closed.is_set():
                return control.response(message, Reason.INVALID_STATE)
            return self._apply_request(control, message)

    def _apply_request(self, control: SubControl, message: ControlMessage) -> ControlMessage:
        if message.operation == Operation.OPEN:
            return self._open_session(control, message)
        if message.operation in (Operation.REGISTER, Operation.UNREGISTER):
            return self._update_registration(control, message)
        if message.operation in (Operation.SUBSCRIBE, Operation.UNSUBSCRIBE):
            return self._update_subscription(control, message)
        return control.response(message, Reason.UNSUPPORTED)

    def _open_session(self, control: SubControl, message: ControlMessage) -> ControlMessage:
        if message.sender == Role.BROKER:
            return control.response(message, Reason.UNSUPPORTED)
        if message.text in self._sessions_by_id or message.text == self.identifier:
            return control.response(message, Reason.DUPLICATE_ID)
        address = control.peer_ip, message.udp_port
        if address in self._sessions_by_endpoint:
            return control.response(message, Reason.INVALID_FIELD)
        self._sessions_by_id[message.text] = control
        self._sessions_by_endpoint[address] = control
        if message.sender == Role.PUBLISHER:
            self._registrations[control] = {}
        else:
            self._subscriptions.add_subscriber(control)
        return control.response(message)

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
        return control.response(message)

    def _on_closed(self, control: SubControl) -> None:
        with self._lock:
            self._sessions.discard(control)
            if self._sessions_by_id.get(control.remote_id) is control:
                del self._sessions_by_id[control.remote_id]
            if self._sessions_by_endpoint.get(control.remote_udp) is control:
                del self._sessions_by_endpoint[control.remote_udp]
            for topic in self._registrations.pop(control, {}):
                if self._topic_owners.get(topic) is control:
                    del self._topic_owners[topic]
            self._subscriptions.discard(control)
            if control.remote_udp is not None:
                self._events.discard(control.remote_udp)

    def subscription_snapshot(self) -> dict[SubControl, dict[str, int]]:
        """Return detached subscription data for diagnostics, never mutable live state."""
        with self._lock:
            return self._subscriptions.snapshot()

    def _on_event(self, message: EventMessage, address: Endpoint) -> None:
        with self._lock:
            publisher = self._sessions_by_endpoint.get(address)
            if message.kind != EventKind.PUBLISH or publisher is None or publisher.state != SessionState.OPEN:
                return
            publication_qos = self._registrations.get(publisher, {}).get(message.topic)
            if publication_qos is None:
                return
            recipients = []
            for subscriber, qos in self._subscriptions.matching(message.topic).items():
                if subscriber.state == SessionState.OPEN and subscriber.remote_udp is not None:
                    recipients.append((subscriber.remote_udp, min(publication_qos, qos)))
            # Routing and queue insertion share the lock with subscription changes.
            self._events.send_many(EventKind.DELIVER, recipients, message.topic, message.publication_id, message.payload)
        # Acknowledge only after every local delivery has been accepted into its queue.
        self._events.acknowledge(message, address)
