"""A bounded lazy heap for keyed deadlines; synchronization belongs to the caller."""

from heapq import heapify, heappop, heappush
from typing import Generic, Hashable, TypeVar


Key = TypeVar("Key", bound=Hashable)


class DeadlineQueue(Generic[Key]):
    """Keep one live deadline per key and discard superseded heap entries lazily."""

    def __init__(self):
        self._heap: list[tuple[float, int, Key]] = []
        self._entries: dict[Key, tuple[float, int]] = {}
        self._generation = 0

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

    def cancel(self, key: Key) -> None:
        self._entries.pop(key, None)
        self._compact()

    def _compact(self) -> None:
        if not self._entries:
            self._heap.clear()
        elif len(self._heap) > max(64, 2 * len(self._entries)):
            self._heap = [(due, generation, item) for item, (due, generation) in self._entries.items()]
            heapify(self._heap)

    def _trim(self) -> None:
        while self._heap:
            due, generation, key = self._heap[0]
            if self._entries.get(key) == (due, generation):
                return
            heappop(self._heap)

    def next_deadline(self) -> float | None:
        self._trim()
        return self._heap[0][0] if self._heap else None

    def pop_ready(self, now: float) -> Key | None:
        self._trim()
        if not self._heap or self._heap[0][0] > now:
            return None
        _, _, key = heappop(self._heap)
        del self._entries[key]
        self._compact()
        return key

    def clear(self) -> None:
        self._entries.clear()
        self._heap.clear()
