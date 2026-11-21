import random
import unittest

from src.common.topics import SubscriptionIndex, matches_filter, valid_filter, valid_topic


TOPIC = "north/station7/temperature"


# Verifica o resultado do índice de subscrições e as cópias para diagnóstico.
class RoutingIndexTests(unittest.TestCase):
    # Compara o encaminhamento indexado com uma pesquisa linear durante alterações.
    def test_index_matches_linear_reference_through_subscription_changes(self):
        generator = random.Random(2718)
        index = SubscriptionIndex()
        reference = {}
        topics = [f"{region}/{station}/{metric}" for region in ("north", "northern", "south") for station in ("station7", "station8") for metric in ("temperature", "humidity")]
        filters = [*topics, "north/*", "northern/*", "south/*", "north/station7/*", "north/station8/*"]
        for _ in range(180):
            subscriber = generator.randrange(12)
            topic_filter = generator.choice(filters)
            operation = generator.randrange(4)
            if operation < 2:
                qos = generator.choice((1, 2))
                index.subscribe(subscriber, topic_filter, qos)
                subscriptions = reference.setdefault(subscriber, {})
                subscriptions[topic_filter] = max(subscriptions.get(topic_filter, 1), qos)
            elif operation == 2:
                index.unsubscribe(subscriber, topic_filter)
                reference.get(subscriber, {}).pop(topic_filter, None)
            else:
                index.discard(subscriber)
                reference.pop(subscriber, None)
            for topic in topics:
                expected = {}
                for owner, subscriptions in reference.items():
                    qos = max((qos for pattern, qos in subscriptions.items() if matches_filter(pattern, topic)), default=0)
                    if qos:
                        expected[owner] = qos
                self.assertEqual(index.matching(topic), expected)

    # Verifica que alterar uma cópia deixa o estado de encaminhamento intacto.
    def test_subscription_snapshot_cannot_mutate_live_routing(self):
        index = SubscriptionIndex()
        index.subscribe("sub1", "north/*", 2)
        snapshot = index.snapshot()
        snapshot["sub1"]["north/*"] = 1
        snapshot["sub2"] = {"north/*": 2}
        self.assertEqual(index.matching(TOPIC), {"sub1": 2})
        index.unsubscribe("sub1", "north/*")
        index.subscribe("sub1", "north/*", 1)
        self.assertEqual(index.matching(TOPIC), {"sub1": 1})


# Testa a correspondência de tópicos com filtros exatos e wildcards.
class TopicMatchingTests(unittest.TestCase):
    # Verifica que a correspondência por prefixo respeita segmentos inteiros.
    def test_topic_matching_uses_complete_prefix_levels(self):
        self.assertTrue(valid_topic("north/station7/temperature"))
        self.assertTrue(valid_filter("north/*"))
        self.assertFalse(valid_topic("north/*"))
        self.assertFalse(valid_filter("north/*/temperature"))
        self.assertTrue(matches_filter("north/station7/*", "north/station7/temperature"))
        self.assertFalse(matches_filter("north/*", "northern/station7/temperature"))
