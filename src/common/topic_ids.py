# Identificadores por sessão para tópicos de três níveis.

from ..protocols.errors import ProtocolError
from .identifiers import valid_identifier


TopicIds = tuple[int, ...]
MAX_DICTIONARY_PREFIXES = 16_384
MAX_DICTIONARY_NAME_BYTES = 2 * 1024 * 1024
MAX_ID = 65_535


# Codifica entre um e três IDs como inteiros big-endian.
def pack_ids(ids: TopicIds) -> bytes:
    if not 1 <= len(ids) <= 3 or not all(0 <= number <= MAX_ID for number in ids):
        raise ProtocolError("Invalid topic ID path")
    return b"".join(number.to_bytes(2, "big") for number in ids)


# Descodifica um caminho com um a três IDs de dois bytes.
def unpack_ids(data: bytes) -> TopicIds:
    if len(data) not in (2, 4, 6):
        raise ProtocolError("Invalid topic ID path length")
    return tuple(int.from_bytes(data[offset:offset + 2], "big") for offset in range(0, len(data), 2))


# Valida um caminho e enumera os seus prefixos da raiz à folha.
def _prefixes(name: str) -> tuple[str, ...]:
    parts = name.split("/")
    if not 1 <= len(parts) <= 3 or not all(valid_identifier(part) and "*" not in part for part in parts):
        raise ProtocolError("Invalid topic name or prefix")
    return tuple("/".join(parts[:depth]) for depth in range(1, len(parts) + 1))


# Associa prefixos a IDs estáveis num sentido da sessão.
class TopicDictionary:
    # Inicializa os índices e os contadores do dicionário.
    def __init__(self):
        self._ids: dict[str, TopicIds] = {}
        self._names: dict[TopicIds, str] = {}
        self._last_child: dict[TopicIds, int] = {}
        self._name_bytes = 0

    # Procura o caminho de IDs instalado para um tópico ou prefixo.
    def ids_for(self, name: str) -> TopicIds | None:
        return self._ids.get(name)

    # Propõe IDs para um nome antes da confirmação do vizinho.
    def propose(self, name: str) -> TopicIds | None:
        ids: TopicIds = ()
        additions = 0
        added_bytes = 0
        for prefix in _prefixes(name):
            known = self._ids.get(prefix)
            if known is None:
                child = self._last_child.get(ids, 0) + 1
                additions += 1
                added_bytes += len(prefix.encode("utf-8"))
                if child > MAX_ID or self._full(additions, added_bytes):
                    return None
                ids += (child,)
            else:
                ids = known
        return ids

    # Valida e instala atomicamente todos os prefixos da declaração.
    def install(self, name: str, ids: TopicIds) -> None:
        prefixes = _prefixes(name)
        if len(ids) != len(prefixes) or not all(1 <= number <= MAX_ID for number in ids):
            raise ProtocolError("Invalid topic definition")
        pairs = [(prefix, ids[:depth]) for depth, prefix in enumerate(prefixes, 1)]
        additions = [prefix for prefix in prefixes if prefix not in self._ids]
        added_bytes = sum(len(prefix.encode("utf-8")) for prefix in additions)
        if self._full(len(additions), added_bytes):
            raise ProtocolError("Topic dictionary is full")
        for prefix, path in pairs:
            if self._ids.get(prefix, path) != path or self._names.get(path, prefix) != prefix:
                raise ProtocolError("Conflicting topic definition")
        for prefix, path in pairs:
            self._ids[prefix] = path
            self._names[path] = prefix
            parent, child = path[:-1], path[-1]
            self._last_child[parent] = max(self._last_child.get(parent, 0), child)
        self._name_bytes += added_bytes

    # Verifica se uma declaração ultrapassa algum limite do dicionário.
    def _full(self, additions: int, added_bytes: int) -> bool:
        return (len(self._ids) + additions > MAX_DICTIONARY_PREFIXES
                or self._name_bytes + added_bytes > MAX_DICTIONARY_NAME_BYTES)

    # Resolve um caminho de IDs instalado para o nome completo.
    def resolve(self, ids: TopicIds) -> str:
        name = self._names.get(ids)
        if name is None:
            raise ProtocolError("Unknown topic ID path")
        return name

    # Resolve um filtro exato ou um prefixo com wildcard final.
    def filter_for(self, ids: TopicIds) -> str:
        if len(ids) in (2, 3) and ids[-1] == 0:
            return self.resolve(ids[:-1]) + "/*"
        if len(ids) == 3:
            return self.resolve(ids)
        raise ProtocolError("Invalid filter ID path")
