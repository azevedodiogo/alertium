# Campos binários dos pedidos ANNOUNCE e WITHDRAW entre brokers.

from enum import IntEnum

from ...common.topic_ids import TopicDictionary, TopicIds, pack_ids, unpack_ids
from ...common.topics import valid_filter, valid_topic
from ..errors import ProtocolError


MAX_CONTROL_BODY = 65_535


# Enumera os subtipos de filtros e declarações de tópicos entre brokers.
class PeerPayload(IntEnum):
    TEXT_FILTER = 0
    ID_FILTER = 1
    DEFINE = 2
    DEFINE_FILTER = 3


# Codifica um filtro como texto ou caminho de IDs com wildcard opcional.
def encode_filter(topic_filter: str, ids: TopicIds | None) -> bytes:
    if ids is None:
        return bytes([PeerPayload.TEXT_FILTER]) + topic_filter.encode("utf-8")
    if topic_filter.endswith("/*"):
        ids += (0,)
    return bytes([PeerPayload.ID_FILTER]) + pack_ids(ids)


# Codifica um nome e os seus IDs, com opção de anunciar também o interesse.
def encode_definition(name: str, ids: TopicIds, *, announce: bool = False) -> bytes | None:
    kind = PeerPayload.DEFINE_FILTER if announce else PeerPayload.DEFINE
    body = bytes([len(ids)]) + pack_ids(ids) + name.encode("utf-8")
    return bytes([kind]) + body if len(body) <= MAX_CONTROL_BODY else None


# Aplica a declaração do vizinho e devolve o filtro afetado, se existir.
def apply_update(data: bytes, dictionary: TopicDictionary, *, withdraw: bool) -> str | None:
    if not data:
        raise ProtocolError("Missing broker control payload")
    try:
        kind = PeerPayload(data[0])
        if kind == PeerPayload.TEXT_FILTER:
            topic_filter = data[1:].decode("utf-8")
        elif kind == PeerPayload.ID_FILTER:
            topic_filter = dictionary.filter_for(unpack_ids(data[1:]))
        else:
            if withdraw or len(data) < 2 or data[1] not in (1, 2, 3):
                raise ProtocolError("Invalid topic declaration")
            end = 2 + 2 * data[1]
            if len(data) <= end:
                raise ProtocolError("Truncated topic declaration")
            ids = unpack_ids(data[2:end])
            name = data[end:].decode("utf-8")
            if kind == PeerPayload.DEFINE:
                if not valid_topic(name):
                    raise ProtocolError("A data topic must have three components")
                dictionary.install(name, ids)
                return None
            if not valid_filter(name):
                raise ProtocolError("Invalid declared filter")
            dictionary.install(name.removesuffix("/*"), ids)
            topic_filter = name
    except ProtocolError:
        raise
    except ValueError as exc:
        raise ProtocolError("Invalid broker control payload") from exc
    if not valid_filter(topic_filter):
        raise ProtocolError("Invalid broker filter")
    return topic_filter
