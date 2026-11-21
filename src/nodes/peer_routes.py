# Índice de filtros por direção para anúncios com split horizon.

from ..common.config import Endpoint
from ..common.topics import topic_filters


# Indexa as origens de cada filtro para encaminhamento seletivo e split horizon.
class PeerRoutes:
    # Inicializa o índice de filtros e o índice inverso das rotas aprendidas.
    def __init__(self):
        self._sources: dict[str, dict[Endpoint | None, int]] = {}
        self._learned: dict[Endpoint, set[str]] = {}

    # Lista os filtros conhecidos para sincronizar uma ligação nova.
    def filters(self) -> tuple[str, ...]:
        return tuple(self._sources)

    # Substitui ou retira o QoS de uma origem para o filtro.
    def update(self, source: Endpoint | None, topic_filter: str, qos: int) -> bool:
        sources = self._sources.get(topic_filter, {})
        if sources.get(source, 0) == qos:
            return False
        if qos:
            sources[source] = qos
            self._sources[topic_filter] = sources
            if source is not None:
                self._learned.setdefault(source, set()).add(topic_filter)
        else:
            del sources[source]
            if not sources:
                del self._sources[topic_filter]
            if source is not None:
                self._learned[source].remove(topic_filter)
                if not self._learned[source]:
                    del self._learned[source]
        return True

    # Retira os filtros aprendidos através de um vizinho que saiu.
    def remove(self, source: Endpoint) -> tuple[str, ...]:
        affected = tuple(self._learned.get(source, ()))
        for topic_filter in affected:
            self.update(source, topic_filter, 0)
        return affected

    # Calcula o maior QoS de interesse a anunciar a este vizinho.
    def advertised_to(self, neighbor: Endpoint, topic_filter: str) -> int:
        sources = self._sources.get(topic_filter, {})
        return max((qos for source, qos in sources.items() if source != neighbor), default=0)

    # Verifica se o vizinho ainda está interessado no tópico.
    def interested(self, neighbor: Endpoint, topic: str) -> bool:
        return any(neighbor in self._sources.get(topic_filter, ()) for topic_filter in topic_filters(topic))

    # Reúne os próximos saltos interessados, excluindo a ligação de origem.
    def next_hops(self, topic: str, ingress: Endpoint | None) -> set[Endpoint]:
        return {
            source
            for topic_filter in topic_filters(topic)
            for source in self._sources.get(topic_filter, ())
            if source is not None and source != ingress
        }
