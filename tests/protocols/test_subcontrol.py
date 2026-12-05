from concurrent.futures import ThreadPoolExecutor
import socket
import threading
import time
import unittest
from unittest.mock import Mock, patch

from src.common.runtime import Runtime
from src.protocols.errors import ProtocolError
from src.protocols.subcontrol.messages import ControlMessage, Function, Operation, Role, decode_control, encode_control
from src.protocols.subcontrol.session import SessionState, SubControl, connect


# Verifica o formato binário e as flags do SubControl.
class SubControlTests(unittest.TestCase):
    # Compara mensagens de controlo representativas com os bytes esperados.
    def test_control_bytes_follow_the_agreed_layout(self):
        subscribe = ControlMessage(Operation.SUBSCRIBE, Function.REQUEST, Role.SUBSCRIBER, "north/*", qos=2)
        expected = b"\x83\x00\x07north/*"
        self.assertEqual(encode_control(subscribe), expected)
        self.assertEqual(decode_control(expected), (subscribe, len(expected)))
        denial = ControlMessage(Operation.CLOSE, Function.NEGATION, Role.BROKER, reason=0)
        self.assertEqual(encode_control(denial), b"\x34\x00")
        self.assertEqual(decode_control(b"\x34\x00"), (denial, 2))

    # Verifica a leitura de mensagens TCP parciais ou concatenadas.
    def test_partial_and_coalesced_control_messages(self):
        opening = ControlMessage(Operation.OPEN, Function.SUCCESS, Role.BROKER, "broker1", 54321)
        encoded = encode_control(opening)
        for length in range(len(encoded)):
            self.assertIsNone(decode_control(encoded[:length]))
        closing = ControlMessage(Operation.CLOSE, Function.REQUEST, Role.SUBSCRIBER)
        combined = encoded + encode_control(closing)
        first, size = decode_control(combined)
        self.assertEqual(first, opening)
        self.assertEqual(decode_control(combined[size:]), (closing, 1))

    # Verifica a rejeição de bytes de controlo com códigos reservados.
    def test_reserved_control_fields_are_rejected(self):
        for header in (0x18, 0x06):
            with self.assertRaises(ProtocolError):
                decode_control(bytes([header]))

    # Verifica que o QoS é codificado no byte de controlo sem alterar o comprimento.
    def test_control_qos_flag_does_not_add_a_payload_byte(self):
        for operation in (Operation.REGISTER, Operation.SUBSCRIBE, Operation.ANNOUNCE):
            for qos in (1, 2):
                with self.subTest(operation=operation, qos=qos):
                    if operation == Operation.ANNOUNCE:
                        message = ControlMessage(operation, Function.REQUEST, Role.BROKER, qos=qos, peer_data=b"\0north/*")
                    else:
                        message = ControlMessage(operation, Function.REQUEST, Role.SUBSCRIBER, "north/*", qos=qos)
                    data = encode_control(message)
                    self.assertEqual(data[0] & 1, qos - 1)
                    self.assertEqual(len(data), 11 if operation == Operation.ANNOUNCE else 10)
                    self.assertEqual(decode_control(data), (message, len(data)))
                    for length in range(len(data)):
                        self.assertIsNone(decode_control(data[:length]))
        with self.assertRaises(ProtocolError):
            encode_control(ControlMessage(Operation.SUBSCRIBE, Function.REQUEST, Role.SUBSCRIBER, "north/*", qos=3))

    # Verifica que as operações sem QoS ignoram a flag.
    def test_control_messages_without_qos_ignore_the_flag(self):
        for operation in Operation:
            for function in Function:
                if function == Function.REQUEST and operation in (
                    Operation.REGISTER, Operation.SUBSCRIBE, Operation.ANNOUNCE,
                ):
                    continue
                with self.subTest(operation=operation, function=function):
                    peer_data = b"\0north/*" if operation == Operation.WITHDRAW and function == Function.REQUEST else b""
                    message = ControlMessage(operation, function, Role.BROKER, "north/*", 43210, qos=2,
                                             listen_port=7310, peer_data=peer_data)
                    data = encode_control(message)
                    self.assertEqual(data[0] & 1, 0)
                    self.assertEqual(decode_control(bytes([data[0] | 1]) + data[1:]), decode_control(data))

    # Verifica que os comprimentos UTF-8 separam pedidos consecutivos.
    def test_control_utf8_byte_lengths_and_back_to_back_requests(self):
        messages = [
            ControlMessage(operation, Function.REQUEST, Role.SUBSCRIBER, "região/*", qos=qos)
            for operation, qos in ((Operation.SUBSCRIBE, 2), (Operation.UNSUBSCRIBE, 1))
        ]
        buffer = b"".join(encode_control(message) for message in messages)
        for expected in messages:
            self.assertEqual(int.from_bytes(buffer[1:3], "big"), len("região/*".encode("utf-8")))
            message, consumed = decode_control(buffer)
            self.assertEqual(message, expected)
            buffer = buffer[consumed:]
        self.assertEqual(buffer, b"")
        with self.assertRaises(ProtocolError):
            decode_control(b"\x82\x00\x01\xff")


# Testa prazos de ligação TCP e o fecho da sessão.
class SessionTests(unittest.TestCase):
    # Verifica que a ligação TCP pode demorar mais do que o intervalo de leitura.
    def test_connection_allows_a_handshake_longer_than_the_poll_interval(self):
        connection = Mock()
        timeout = [None]
        connection.settimeout.side_effect = lambda value: timeout.__setitem__(0, value)

        # Simula uma ligação que só abre se tiver tempo suficiente.
        def delayed_handshake(address):
            if timeout[0] < 0.15:
                time.sleep(timeout[0])
                raise TimeoutError("Handshake requires 150 ms")
            time.sleep(0.15)

        connection.connect.side_effect = delayed_handshake
        runtime = Runtime(threading.Event())
        with patch("src.protocols.subcontrol.session.CONNECT_TIMEOUT", 0.4), patch("src.protocols.subcontrol.session.socket.socket", return_value=connection), patch.object(SubControl, "start"), patch.object(SubControl, "request"):
            control = connect("pub1", Role.PUBLISHER, 12345, ("127.0.0.1", 7310), runtime)
        connection.connect.assert_called_once()
        self.assertGreater(connection.settimeout.call_args_list[0].args[0], 0.15)
        self.assertEqual(connection.settimeout.call_args_list[-1].args[0], 0.1)
        control.abort()

    # Abre uma sessão real entre um subscritor e um broker de teste.
    def open_session_pair(self):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
            listener.bind(("127.0.0.1", 0))
            listener.listen()
            client_socket = socket.create_connection(listener.getsockname())
            self.addCleanup(client_socket.close)
            server_socket, _ = listener.accept()
            self.addCleanup(server_socket.close)

        # Aceita o pedido OPEN com o endereço UDP do broker.
        def accept(control, message):
            return control.response(message)

        client = SubControl(client_socket, "sub1", Role.SUBSCRIBER, 40001)
        server = SubControl(server_socket, "broker1", Role.BROKER, 40002, accept)
        self.addCleanup(client.close)
        self.addCleanup(server.close)
        client.start()
        server.start()
        client.request(Operation.OPEN, "sub1", 40001)
        return client, server

    # Verifica que dois CLOSE que já se cruzaram recebem ambas as confirmações.
    def test_simultaneous_close_does_not_deadlock(self):
        client, server = self.open_session_pair()
        self.assertEqual(client.remote_udp, ("127.0.0.1", 40002))
        self.assertEqual(server.remote_udp, ("127.0.0.1", 40001))
        self.assertFalse(client._reader_thread.daemon)
        self.assertFalse(server._reader_thread.daemon)
        barrier = threading.Barrier(2)

        # Só trata o pedido quando os dois lados já o receberam.
        def synchronize_receivers(handle):
            # Espera pelo outro recetor antes de responder ao CLOSE.
            def handle_request(message):
                if message.operation == Operation.CLOSE:
                    barrier.wait(timeout=2)
                handle(message)
            return handle_request

        client._handle_request = synchronize_receivers(client._handle_request)
        server._handle_request = synchronize_receivers(server._handle_request)
        with ThreadPoolExecutor(max_workers=2) as workers:
            results = [workers.submit(control.request, Operation.CLOSE) for control in (client, server)]
            for result in results:
                self.assertEqual(result.result(timeout=3).function, Function.SUCCESS)

        for control in (client, server):
            self.assertTrue(control.closed.wait(1))
            control._reader_thread.join(timeout=1)
            self.assertFalse(control._reader_thread.is_alive())
            self.assertEqual(control.state, SessionState.CLOSED)
            self.assertEqual(control._socket.fileno(), -1)

    # Reproduz a corrida em que o pedido remoto chega antes do envio local.
    def test_peer_close_cancels_pending_local_close_before_send(self):
        client, server = self.open_session_pair()
        local_pending = threading.Event()
        resume_local = threading.Event()
        original_send = client.send

        # Suspende o pedido local antes do acesso ao socket.
        def pause_local_request(message):
            if message.operation == Operation.CLOSE and message.function == Function.REQUEST:
                local_pending.set()
                if not resume_local.wait(3):
                    raise TimeoutError("Test did not resume the local CLOSE")
            original_send(message)

        client.send = pause_local_request
        with patch.object(client, "_socket", wraps=client._socket) as connection:
            with ThreadPoolExecutor(max_workers=1) as worker:
                local = worker.submit(client.request, Operation.CLOSE)
                try:
                    self.assertTrue(local_pending.wait(2))
                    self.assertEqual(server.request(Operation.CLOSE, timeout=2).function, Function.SUCCESS)
                    self.assertTrue(client.closed.wait(2))
                finally:
                    resume_local.set()
                self.assertEqual(local.result(timeout=2), ControlMessage(Operation.CLOSE, Function.SUCCESS, Role.BROKER))
            connection.sendall.assert_called_once_with(encode_control(ControlMessage(Operation.CLOSE, Function.SUCCESS, Role.SUBSCRIBER)))
