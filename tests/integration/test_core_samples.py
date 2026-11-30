from pathlib import Path
import unittest
import xml.etree.ElementTree as ET

from src.common.config import read_config, Subscription
from src.protocols.subcontrol.messages import Role


TEMPERATURE = "north/station7/temperature"
ROOT = Path(__file__).resolve().parents[2]


# Verifica o tráfego e os interesses no cenário de exemplo da fase 3.
class CoreSamplesTests(unittest.TestCase):
    # Verifica que os fluxos cobrem G1, G2 e um destino sem interesse.
    def test_phase3_configurations_cover_mixed_qos_overlap_and_no_interest(self):
        directory = ROOT / "core-tests/phase-3/config"
        publishers = {f"pub{number}": read_config(directory / f"publisher{number}.conf", Role.PUBLISHER) for number in range(1, 4)}
        subscribers = {f"sub{number}": read_config(directory / f"subscriber{number}.conf", Role.SUBSCRIBER) for number in range(1, 7)}
        broker = read_config(directory / "broker.conf", Role.BROKER)
        self.assertEqual(broker.bind, "10.0.3.20")
        self.assertEqual(broker.peers, ())
        self.assertEqual(sum(flow.count for config in publishers.values() for flow in config.publish), 520)
        self.assertEqual(len({flow.topic for config in publishers.values() for flow in config.publish}), 4)
        self.assertEqual({flow.qos for config in publishers.values() for flow in config.publish}, {1, 2})
        self.assertEqual(len(subscribers["sub1"].subscribe), 2)
        self.assertEqual(subscribers["sub2"].subscribe, (Subscription(TEMPERATURE, 1),))
        self.assertEqual(subscribers["sub3"].subscribe, (Subscription(TEMPERATURE, 2),))
        self.assertEqual(subscribers["sub6"].subscribe, (Subscription("east/*", 2),))
        self.assertTrue(all(not config.actions for config in subscribers.values()))


# Verifica a conformidade da topologia CORE com o enunciado.
class CoreTopologyTests(unittest.TestCase):
    # Verifica os endereços e ligações definidos no XML da topologia.
    def test_topology_matches_the_assignment_addresses_and_links(self):
        path = ROOT / "core-tests/topology.xml"
        root = ET.parse(path).getroot()
        nodes = {node.get("id"): node for section in ("devices", "networks") for node in root.find(section)}
        self.assertEqual(len(nodes), 21)
        routers = [node for node in nodes.values() if node.get("type") == "router"]
        switches = [node for node in nodes.values() if node.get("type") == "SWITCH"]
        self.assertEqual(len(routers), 4)
        self.assertEqual(len(switches), 5)
        addresses = {}
        pairs = set()
        for edge in root.find("links"):
            left, right = edge.get("node1"), edge.get("node2")
            pairs.add(frozenset((nodes[left].get("name"), nodes[right].get("name"))))
            for side, node_id in (("iface1", left), ("iface2", right)):
                iface = edge.find(side)
                if iface is not None:
                    self.assertEqual(iface.get("ip4_mask"), "24")
                    addresses.setdefault(nodes[node_id].get("name"), set()).add(iface.get("ip4"))
        self.assertEqual(len(pairs), 21)
        for number in range(1, 4):
            self.assertEqual(addresses[f"pub{number}"], {f"10.0.1.{number + 9}"})
            self.assertEqual(addresses[f"broker{number}"], {f"10.0.{number + 2}.20"})
        for number in range(1, 7):
            self.assertEqual(addresses[f"sub{number}"], {f"10.0.2.{number + 30}"})
        for number, (left, right) in enumerate((("r1", "r2"), ("r2", "r3"), ("r3", "r4"), ("r4", "r1")), 11):
            self.assertIn(frozenset((left, right)), pairs)
            self.assertIn(f"10.0.{number}.1", addresses[left])
            self.assertIn(f"10.0.{number}.2", addresses[right])
