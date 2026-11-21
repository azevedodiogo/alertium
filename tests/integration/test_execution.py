from collections import Counter
import signal
import socket
import time

from tests.support.processes import ProcessHarness


# Testa o lançador e os primeiros cenários de entrega de ponta a ponta.
class PhaseOneTests(ProcessHarness):
    # Verifica o arranque, a primeira entrega e o fim antecipado do drain.
    def test_contract_first_delivery_and_early_drain(self):
        before = time.time_ns() // 1_000_000
        publisher = self.publisher()
        self.subscriber(filters="subscribe=north/* qos=1\nsubscribe=north/station7/* qos=2\n")
        self.broker()
        publisher.communicate(timeout=1.8)
        self.assertLess(time.time_ns() // 1_000_000 - before, 1800)
        self.finish()
        publications, deliveries = self.rows("pub1"), self.rows("sub1")
        self.assertEqual(len(publications), 8)
        self.assertEqual(Counter(tuple(row[2:]) for row in publications), Counter(tuple(row[2:]) for row in deliveries))
        self.assertTrue(all(len(row) == 4 and row[1] == "sub1" for row in deliveries))
        self.assertGreaterEqual(int(publications[0][0]) - before, 330)
        self.assertTrue(all(before <= int(row[0]) <= time.time_ns() // 1_000_000 for row in deliveries))

    # Verifica que o publicador espera pelo OPEN e usa a porta UDP anunciada.
    def test_publisher_waits_for_control_acceptance_and_uses_the_announced_udp_port(self):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener, socket.socket(
            socket.AF_INET, socket.SOCK_DGRAM,
        ) as data:
            listener.bind(("127.0.0.1", self.control_port))
            listener.listen()
            listener.settimeout(3)
            data.bind(("127.0.0.1", self.data_port))
            data.settimeout(0.1)
            publisher = self.publisher(
                flows="publish=north/station7/temperature qos=2 count=1 rate=1\n",
                start_after=0, drain=2,
            )
            connection, _ = listener.accept()
            with connection:
                connection.settimeout(2)

                # Lê um número exato de bytes da sessão TCP de teste.
                def receive_exact(length):
                    received = bytearray()
                    while len(received) < length:
                        part = connection.recv(length - len(received))
                        self.assertTrue(part, "Publisher closed TCP before completing the message")
                        received.extend(part)
                    return bytes(received)

                opening = receive_exact(9)
                self.assertEqual(opening[:7], b"\x00\x00\x04pub1")
                with self.assertRaises(socket.timeout):
                    data.recvfrom(65535)
                connection.sendall(b"\x0c\x00\x07broker1" + self.data_port.to_bytes(2, "big"))
                topic = b"north/station7/temperature"
                registration = receive_exact(3 + len(topic))
                self.assertEqual(registration, b"\x41" + len(topic).to_bytes(2, "big") + topic)
                with self.assertRaises(socket.timeout):
                    data.recvfrom(65535)
                connection.sendall(b"\x4c")
                data.settimeout(2)
                publication, address = data.recvfrom(65535)
                self.assertEqual(address[1], int.from_bytes(opening[-2:], "big"))
                self.assertEqual(publication, (
                    b"\x20\x00\x00\x00\x01\x00\x00\x00\x01"
                    + len(topic).to_bytes(2, "big") + b"\x00\x07" + topic + b"value=1"
                ))
                data.sendto(b"\x80" + publication[1:5] + bytes(4), address)
                self.assertEqual(receive_exact(1), b"\x20")
                connection.sendall(b"\x2c")
                self.assertEqual(connection.recv(1), b"")
            publisher.communicate(timeout=2)
            self.assertEqual(publisher.returncode, 0)
            self.assertEqual(len(self.rows("pub1")), 1)

    # Verifica a distribuição seletiva com vários processos publicadores.
    def test_multiple_publishers_and_selective_fanout(self):
        self.subscriber("sub1", "subscribe=north/* qos=2\nsubscribe=north/station7/* qos=1\n")
        self.subscriber("sub2", "subscribe=north/station7/temperature qos=1\n")
        self.subscriber("sub3", "subscribe=south/* qos=2\n")
        self.publisher("pub1", (
            "publish=north/station7/temperature qos=2 count=30 rate=100\n"
            "publish=north/station7/humidity qos=1 count=20 rate=80\n"
        ))
        self.publisher("pub2", "publish=south/station2/temperature qos=2 count=25 rate=90\n")
        self.broker()
        self.finish()
        north = {tuple(row[2:]) for row in self.rows("pub1")}
        south = {tuple(row[2:]) for row in self.rows("pub2")}
        self.assertEqual(len(self.rows("sub1")), 50)
        self.assertEqual({tuple(row[2:]) for row in self.rows("sub1")}, north)
        self.assertEqual({tuple(row[2:]) for row in self.rows("sub2")}, {key for key in north if key[0].endswith("temperature")})
        self.assertEqual(len(self.rows("sub3")), 25)
        self.assertEqual({tuple(row[2:]) for row in self.rows("sub3")}, south)

    # Verifica que os clientes aceitam listas vazias de fluxos ou filtros.
    def test_empty_flow_and_subscription_lists(self):
        publisher = self.publisher(flows="", start_after=10, drain=20)
        self.subscriber(filters="", duration=0.8)
        self.broker(duration=1)
        publisher.communicate(timeout=1.5)
        self.finish()
        self.assertEqual(self.rows("pub1"), [])
        self.assertEqual(self.rows("sub1"), [])

    # Verifica quando os filtros temporizados começam e deixam de selecionar tráfego.
    def test_timed_subscription_and_cancellation(self):
        before = time.time_ns() // 1_000_000
        self.subscriber("sub1", (
            "subscribe=north/* qos=1\nat=0.8 unsubscribe=north/*\n"
            "at=1.2 subscribe=south/* qos=2\n"
        ), duration=2.1)
        self.publisher("pub1", (
            "publish=north/station7/temperature qos=1 count=30 rate=20\n"
            "publish=south/station7/temperature qos=2 count=30 rate=20\n"
        ), start_after=0.25)
        self.broker(duration=2.5)
        self.finish()
        north = [row for row in self.rows("sub1") if row[2].startswith("north/")]
        south = [row for row in self.rows("sub1") if row[2].startswith("south/")]
        self.assertTrue(north)
        self.assertTrue(south)
        self.assertTrue(all(int(row[0]) < before + 1050 for row in north))
        self.assertTrue(all(int(row[0]) >= before + 1150 for row in south))
        self.assertTrue(all(row[2].startswith(("north/", "south/")) for row in self.rows("sub1")))

    # Verifica que os três papéis tratam SIGTERM e terminam dentro do prazo.
    def test_sigterm_finishes_within_the_contract_grace_period(self):
        broker = self.broker(duration=30)
        subscriber = self.subscriber(duration=30)
        publisher = self.publisher(flows="publish=north/station7/temperature qos=1 count=1000 rate=20\n")
        deadline = time.monotonic() + 4
        while time.monotonic() < deadline:
            path = self.directory / "sub1.log"
            if path.exists() and len(path.read_text().splitlines()) >= 3:
                break
            time.sleep(0.02)
        self.assertGreaterEqual(len(self.rows("sub1")), 3)
        for process in (publisher, subscriber, broker):
            process.send_signal(signal.SIGTERM)
        self.finish()

    # Verifica que os registos do publicador sobrevivem a um fim abrupto.
    def test_publisher_log_is_flushed_before_sigkill(self):
        self.broker(duration=30)
        self.subscriber(duration=30)
        publisher = self.publisher(flows="publish=north/station7/temperature qos=1 count=1000 rate=20\n")
        deadline = time.monotonic() + 4
        while time.monotonic() < deadline:
            path = self.directory / "pub1.log"
            if path.exists() and len(path.read_text().splitlines()) >= 3:
                break
            time.sleep(0.02)
        before = self.rows("pub1")
        self.assertGreaterEqual(len(before), 3)
        publisher.kill()
        publisher.communicate(timeout=2)
        self.assertEqual(publisher.returncode, -signal.SIGKILL)
        self.assertEqual(self.rows("pub1")[:len(before)], before)
