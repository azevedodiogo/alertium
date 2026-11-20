"""Three-level topic matching and subscription indexing without scanning all filters."""

from collections.abc import Hashable, Mapping
from typing import Generic, TypeVar

from .identifiers import valid_identifier


def valid_topic(topic: str) -> bool:
    parts = topic.split("/")
    return len(parts) == 3 and all(
        valid_identifier(part) and "*" not in part for part in parts
    )


def valid_filter(topic_filter: str) -> bool:
    if valid_topic(topic_filter):
        return True
    parts = topic_filter.split("/")
    return len(parts) in (2, 3) and parts[-1] == "*" and all(
        valid_identifier(part) and "*" not in part for part in parts[:-1]
    )


def matches_filter(topic_filter: str, topic: str) -> bool:
    return topic.startswith(topic_filter[:-1]) if topic_filter.endswith("/*") else topic == topic_filter


def topic_filters(topic: str) -> tuple[str, str, str]:
    """Return the only three filters that can match an already validated topic."""
    region, station, _ = topic.split("/", 2)
    return topic, f"{region}/{station}/*", f"{region}/*"


def matching_qos(filters: Mapping[str, int], topic: str) -> int:
    """Return the strongest matching QoS, or zero when there is no interest."""
    exact, station, region = topic_filters(topic)
    return max(filters.get(exact, 0), filters.get(station, 0), filters.get(region, 0))


SubscriberKey = TypeVar("SubscriberKey", bound=Hashable)


class SubscriptionIndex(Generic[SubscriberKey]):
    """Index filters by subscriber and subscribers by filter; the owner supplies locking."""

    def __init__(self):
        self._by_subscriber: dict[SubscriberKey, dict[str, int]] = {}
        self._by_filter: dict[str, dict[SubscriberKey, int]] = {}

    def add_subscriber(self, subscriber: SubscriberKey) -> None:
        self._by_subscriber.setdefault(subscriber, {})

    def subscribe(self, subscriber: SubscriberKey, topic_filter: str, qos: int) -> None:
        filters = self._by_subscriber.setdefault(subscriber, {})
        effective = max(filters.get(topic_filter, 1), qos)
        filters[topic_filter] = effective
        self._by_filter.setdefault(topic_filter, {})[subscriber] = effective

    def unsubscribe(self, subscriber: SubscriberKey, topic_filter: str) -> None:
        self._by_subscriber.get(subscriber, {}).pop(topic_filter, None)
        subscribers = self._by_filter.get(topic_filter)
        if subscribers is not None:
            subscribers.pop(subscriber, None)
            if not subscribers:
                del self._by_filter[topic_filter]

    def discard(self, subscriber: SubscriberKey) -> None:
        for topic_filter in tuple(self._by_subscriber.get(subscriber, {})):
            self.unsubscribe(subscriber, topic_filter)
        self._by_subscriber.pop(subscriber, None)

    def matching(self, topic: str) -> dict[SubscriberKey, int]:
        interested: dict[SubscriberKey, int] = {}
        for topic_filter in topic_filters(topic):
            for subscriber, qos in self._by_filter.get(topic_filter, {}).items():
                interested[subscriber] = max(interested.get(subscriber, 0), qos)
        return interested

    def accepts(self, subscriber: SubscriberKey, topic: str) -> bool:
        return bool(matching_qos(self._by_subscriber.get(subscriber, {}), topic))

    def subscribers(self) -> tuple[SubscriberKey, ...]:
        return tuple(self._by_subscriber)

    def snapshot(self) -> dict[SubscriberKey, dict[str, int]]:
        return {subscriber: dict(filters) for subscriber, filters in self._by_subscriber.items()}
