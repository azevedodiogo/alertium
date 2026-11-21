# Correspondência de tópicos de três níveis por índice de subscrições.

from collections.abc import Hashable, Mapping
from typing import Generic, TypeVar

from .identifiers import valid_identifier


# Verifica que o tópico tem três segmentos concretos.
def valid_topic(topic: str) -> bool:
    parts = topic.split("/")
    return len(parts) == 3 and all(
        valid_identifier(part) and "*" not in part for part in parts
    )


# Aceita um tópico exato ou um prefixo válido com wildcard final.
def valid_filter(topic_filter: str) -> bool:
    if valid_topic(topic_filter):
        return True
    parts = topic_filter.split("/")
    return len(parts) in (2, 3) and parts[-1] == "*" and all(
        valid_identifier(part) and "*" not in part for part in parts[:-1]
    )


# Verifica se o tópico corresponde ao filtro exato ou ao prefixo.
def matches_filter(topic_filter: str, topic: str) -> bool:
    return topic.startswith(topic_filter[:-1]) if topic_filter.endswith("/*") else topic == topic_filter


# Devolve os três filtros possíveis para um tópico concreto.
def topic_filters(topic: str) -> tuple[str, str, str]:
    region, station, _ = topic.split("/", 2)
    return topic, f"{region}/{station}/*", f"{region}/*"


# Devolve o maior QoS correspondente, ou zero sem interesse.
def matching_qos(filters: Mapping[str, int], topic: str) -> int:
    exact, station, region = topic_filters(topic)
    return max(filters.get(exact, 0), filters.get(station, 0), filters.get(region, 0))


SubscriberKey = TypeVar("SubscriberKey", bound=Hashable)


# Indexa filtros nos dois sentidos para procurar interessados e limpar sessões.
class SubscriptionIndex(Generic[SubscriberKey]):
    # Inicializa os índices de subscrições e os contadores de QoS por filtro.
    def __init__(self):
        self._by_subscriber: dict[SubscriberKey, dict[str, int]] = {}
        self._by_filter: dict[str, dict[SubscriberKey, int]] = {}
        self._qos_two: dict[str, int] = {}

    # Adiciona um subscritor com um conjunto de filtros vazio.
    def add_subscriber(self, subscriber: SubscriberKey) -> None:
        self._by_subscriber.setdefault(subscriber, {})

    # Instala o filtro e mantém o maior QoS se já existir.
    def subscribe(self, subscriber: SubscriberKey, topic_filter: str, qos: int) -> None:
        filters = self._by_subscriber.setdefault(subscriber, {})
        previous = filters.get(topic_filter, 0)
        effective = max(previous, qos)
        filters[topic_filter] = effective
        self._by_filter.setdefault(topic_filter, {})[subscriber] = effective
        if effective == 2 and previous != 2:
            self._qos_two[topic_filter] = self._qos_two.get(topic_filter, 0) + 1

    # Remove um filtro e atualiza os índices e o contador de QoS.
    def unsubscribe(self, subscriber: SubscriberKey, topic_filter: str) -> None:
        filters = self._by_subscriber.get(subscriber)
        if filters is None or topic_filter not in filters:
            return
        if filters.pop(topic_filter) == 2:
            remaining = self._qos_two[topic_filter] - 1
            if remaining:
                self._qos_two[topic_filter] = remaining
            else:
                del self._qos_two[topic_filter]
        subscribers = self._by_filter.get(topic_filter)
        if subscribers is not None:
            subscribers.pop(subscriber, None)
            if not subscribers:
                del self._by_filter[topic_filter]

    # Remove um subscritor e devolve os filtros afetados.
    def discard(self, subscriber: SubscriberKey) -> tuple[str, ...]:
        affected = tuple(self._by_subscriber.get(subscriber, {}))
        for topic_filter in affected:
            self.unsubscribe(subscriber, topic_filter)
        self._by_subscriber.pop(subscriber, None)
        return affected

    # Devolve o maior QoS pedido para este filtro exato.
    def maximum_qos(self, topic_filter: str) -> int:
        if topic_filter in self._qos_two:
            return 2
        return int(topic_filter in self._by_filter)

    # Reúne cada subscritor interessado uma vez, com o maior QoS aplicável.
    def matching(self, topic: str) -> dict[SubscriberKey, int]:
        interested: dict[SubscriberKey, int] = {}
        for topic_filter in topic_filters(topic):
            for subscriber, qos in self._by_filter.get(topic_filter, {}).items():
                interested[subscriber] = max(interested.get(subscriber, 0), qos)
        return interested

    # Verifica se o subscritor ainda tem interesse num tópico.
    def accepts(self, subscriber: SubscriberKey, topic: str) -> bool:
        return bool(matching_qos(self._by_subscriber.get(subscriber, {}), topic))

    # Lista as sessões de subscritores indexadas.
    def subscribers(self) -> tuple[SubscriberKey, ...]:
        return tuple(self._by_subscriber)

    # Devolve cópias independentes das tabelas de filtros para diagnóstico.
    def snapshot(self) -> dict[SubscriberKey, dict[str, int]]:
        return {subscriber: dict(filters) for subscriber, filters in self._by_subscriber.items()}
