# Heap de prazos por chave com limpeza diferida e sincronização externa.

from heapq import heapify, heappop, heappush
from typing import Generic, Hashable, TypeVar


Key = TypeVar("Key", bound=Hashable)


# Mantém um prazo ativo por chave numa heap com limpeza diferida.
class DeadlineQueue(Generic[Key]):
    # Inicializa a heap e a tabela dos prazos ativos.
    def __init__(self):
        self._heap: list[tuple[float, int, Key]] = []
        self._entries: dict[Key, tuple[float, int]] = {}
        self._generation = 0

    # Agenda um prazo se for anterior ao trabalho já previsto para a chave.
    def schedule(self, key: Key, deadline: float) -> bool:
        current = self._entries.get(key)
        if current is not None and current[0] <= deadline:
            return False
        self._generation += 1
        entry = deadline, self._generation
        self._entries[key] = entry
        heappush(self._heap, (*entry, key))
        self._compact()
        return True

    # Invalida o prazo agendado de uma chave.
    def cancel(self, key: Key) -> None:
        self._entries.pop(key, None)
        self._compact()

    # Reconstrói a heap quando há demasiadas entradas obsoletas.
    def _compact(self) -> None:
        if not self._entries:
            self._heap.clear()
        elif len(self._heap) > max(64, 2 * len(self._entries)):
            self._heap = [(due, generation, item) for item, (due, generation) in self._entries.items()]
            heapify(self._heap)

    # Remove entradas obsoletas até encontrar um prazo ativo na cabeça da heap.
    def _trim(self) -> None:
        while self._heap:
            due, generation, key = self._heap[0]
            if self._entries.get(key) == (due, generation):
                return
            heappop(self._heap)

    # Devolve o prazo ativo mais próximo, se existir.
    def next_deadline(self) -> float | None:
        self._trim()
        return self._heap[0][0] if self._heap else None

    # Remove e devolve a próxima chave com prazo atingido.
    def pop_ready(self, now: float) -> Key | None:
        self._trim()
        if not self._heap or self._heap[0][0] > now:
            return None
        _, _, key = heappop(self._heap)
        del self._entries[key]
        self._compact()
        return key

    # Descarta todo o trabalho agendado.
    def clear(self) -> None:
        self._entries.clear()
        self._heap.clear()
