import unittest

from src.protocols.eventcast.deadlines import DeadlineQueue


# Verifica a ordem e os limites de memória da heap de prazos.
class DeadlineQueueTests(unittest.TestCase):
    # Testa reagendamento, cancelamento e reutilização de uma chave.
    def test_replacement_cancellation_and_key_reuse_preserve_deadline_order(self):
        queue = DeadlineQueue()
        queue.schedule("a", 10)
        queue.schedule("b", 7)
        self.assertFalse(queue.schedule("a", 12))
        queue.schedule("a", 5)
        self.assertIsNone(queue.pop_ready(4))
        self.assertEqual(queue.pop_ready(5), "a")
        queue.schedule("a", 20)
        queue.cancel("a")
        queue.schedule("a", 8)
        self.assertEqual(queue.pop_ready(7), "b")
        self.assertEqual(queue.pop_ready(8), "a")
        self.assertIsNone(queue.next_deadline())

    # Testa reagendamentos repetidos sem acumular entradas obsoletas.
    def test_frequent_rescheduling_has_bounded_heap_storage(self):
        queue = DeadlineQueue()
        for due in range(10000, 0, -1):
            queue.schedule("peer", due)
        self.assertEqual(queue.next_deadline(), 1)
        self.assertLessEqual(len(queue._heap), 64)
        queue.cancel("peer")
        self.assertIsNone(queue.next_deadline())
