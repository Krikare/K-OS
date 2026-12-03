"""Checks for registration messages, the Manager server, and the node registry."""

import json
import socket
import sys
import threading
import time
import unittest
import uuid
from pathlib import Path
from unittest.mock import patch


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from manager import (  # noqa: E402
    health_monitor,
    open_listening_socket,
    serve,
    shutdown_manager,
    snapshot_registry,
)
from protocol import (  # noqa: E402
    MAX_MESSAGE_BYTES,
    MessageReader,
    ProtocolError,
    RegistrationRejected,
    add_node,
    send_message,
    validate_registration,
)
from worker import manager_host_from_arguments, send_registration  # noqa: E402


class ChunkSocket:
    """A stand-in for a TCP socket that returns prepared pieces from recv()."""

    def __init__(self, chunks):
        self.chunks = list(chunks)

    def recv(self, size):
        if not self.chunks:
            return b""
        chunk = self.chunks[0]
        piece = chunk[:size]
        remainder = chunk[size:]
        if remainder:
            self.chunks[0] = remainder
        else:
            del self.chunks[0]
        return piece


def registration(node):
    return {"type": "register", "protocol_version": 1, "node": node}


def sample_node():
    return {
        "node_id": str(uuid.uuid4()),
        "hostname": "kos-worker",
        "ip_address": "192.168.252.3",
        "cpu_cores": 1,
        "ram_total_bytes": 1000,
        "ram_available_bytes": 400,
        "os": "Linux",
        "os_release": "6.8.0",
        "architecture": "aarch64",
    }


class RunningManager:
    """A Manager accept loop on an unused localhost port.

    The health thread is running, but its offline threshold is far away so a
    slow test does not turn a fresh registration into a recovery.
    """

    def __init__(self, client_timeout=2, clock=None, offline_after=3600, health_interval=1):
        self.registry = {}
        self.lock = threading.Lock()
        self.threads = []
        self.handlers = []
        self.threads_lock = threading.Lock()
        self.connections = set()
        self.connections_lock = threading.Lock()
        self.started = threading.Condition()
        self.stop_event = threading.Event()
        self.clock = time.monotonic if clock is None else clock
        self.server = open_listening_socket("127.0.0.1", 0)
        self.port = self.server.getsockname()[1]
        self.health_thread = threading.Thread(
            target=health_monitor,
            args=(self.registry, self.lock, self.stop_event),
            kwargs={
                "clock": self.clock,
                "offline_after": offline_after,
                "interval": health_interval,
            },
            name="health-monitor",
            daemon=False,
        )
        self.health_thread.start()
        self.serve_thread = threading.Thread(
            target=serve,
            args=(self.server, self.registry, self.lock, self.threads),
            kwargs={
                "client_timeout": client_timeout,
                "stop_event": self.stop_event,
                "on_handler_started": self._handler_started,
                "clock": self.clock,
                "connections": self.connections,
                "connections_lock": self.connections_lock,
                "threads_lock": self.threads_lock,
            },
        )
        self.serve_thread.start()

    def _handler_started(self, handler):
        with self.started:
            self.handlers.append(handler)
            self.started.notify_all()

    def wait_for_handlers(self, count):
        with self.started:
            while len(self.handlers) < count:
                if not self.started.wait(2):
                    raise AssertionError(
                        f"Expected {count} handlers, saw {len(self.handlers)}."
                    )
            return list(self.handlers)

    def snapshot(self):
        return snapshot_registry(self.registry, self.lock)

    def stop(self):
        shutdown_manager(
            self.stop_event,
            self.server,
            self.threads,
            self.threads_lock,
            self.connections,
            self.connections_lock,
            health_thread=self.health_thread,
            serve_thread=self.serve_thread,
            join_timeout=2,
        )


class MessageReaderTests(unittest.TestCase):
    def test_partial_message_is_joined(self):
        payload = b'{"type": "register", "protocol_version": 1}\n'
        reader = MessageReader(ChunkSocket([payload[:12], payload[12:]]))
        self.assertEqual(
            reader.read_message(),
            {"type": "register", "protocol_version": 1},
        )

    def test_two_messages_in_one_read_are_both_kept(self):
        first = {"type": "register", "protocol_version": 1}
        second = {"type": "register_ack", "status": "accepted", "node_id": "abc"}
        combined = (json.dumps(first) + "\n" + json.dumps(second) + "\n").encode("utf-8")
        reader = MessageReader(ChunkSocket([combined]))
        self.assertEqual(reader.read_message(), first)
        self.assertEqual(reader.read_message(), second)

    def test_socketpair_delivers_a_split_message(self):
        left, right = socket.socketpair()
        left.settimeout(2)
        reader = MessageReader(left)
        payload = b'{"type": "register", "protocol_version": 1}\n'
        sender = threading.Thread(target=right.sendall, args=(payload[10:],))
        right.sendall(payload[:10])
        sender.start()
        try:
            self.assertEqual(reader.read_message()["type"], "register")
        finally:
            sender.join(timeout=2)
            left.close()
            right.close()

    def test_empty_connection_is_an_error(self):
        reader = MessageReader(ChunkSocket([]))
        with self.assertRaises(ProtocolError):
            reader.read_message()

    def test_incomplete_message_is_an_error(self):
        reader = MessageReader(ChunkSocket([b'{"type": "register"']))
        with self.assertRaises(ProtocolError):
            reader.read_message()

    def test_malformed_json_is_an_error(self):
        reader = MessageReader(ChunkSocket([b"{not json}\n"]))
        with self.assertRaises(ProtocolError):
            reader.read_message()

    def test_invalid_utf8_is_an_error(self):
        reader = MessageReader(ChunkSocket([b"\xff\n"]))
        with self.assertRaises(ProtocolError):
            reader.read_message()

    def test_json_value_that_is_not_an_object_is_an_error(self):
        reader = MessageReader(ChunkSocket([b"123\n"]))
        with self.assertRaises(ProtocolError):
            reader.read_message()

    def test_message_over_64_kb_is_an_error(self):
        oversized = b"{" + (b"a" * (MAX_MESSAGE_BYTES + 10))
        reader = MessageReader(ChunkSocket([oversized]))
        with self.assertRaises(ProtocolError):
            reader.read_message()


class ValidationTests(unittest.TestCase):
    def test_unsupported_protocol_version_is_rejected(self):
        message = registration(sample_node())
        message["protocol_version"] = 2
        with self.assertRaises(ProtocolError):
            validate_registration(message)

    def test_boolean_protocol_version_is_rejected(self):
        message = registration(sample_node())
        message["protocol_version"] = True
        with self.assertRaises(ProtocolError):
            validate_registration(message)

    def test_missing_field_is_rejected(self):
        node = sample_node()
        del node["hostname"]
        with self.assertRaises(ProtocolError):
            validate_registration(registration(node))

    def test_invalid_uuid_is_rejected(self):
        node = sample_node()
        node["node_id"] = "not-a-uuid"
        with self.assertRaises(ProtocolError):
            validate_registration(registration(node))

    def test_boolean_cpu_count_is_rejected(self):
        node = sample_node()
        node["cpu_cores"] = True
        with self.assertRaises(ProtocolError):
            validate_registration(registration(node))

    def test_available_ram_above_total_is_rejected(self):
        node = sample_node()
        node["ram_available_bytes"] = node["ram_total_bytes"] + 1
        with self.assertRaises(ProtocolError):
            validate_registration(registration(node))

    def test_wrong_message_type_is_rejected(self):
        message = registration(sample_node())
        message["type"] = "register_request"
        with self.assertRaises(ProtocolError):
            validate_registration(message)

    def test_duplicate_node_id_does_not_overwrite(self):
        node = sample_node()
        registry = {}
        add_node(registry, node)
        changed = dict(node)
        changed["cpu_cores"] = 99
        with self.assertRaises(RegistrationRejected):
            add_node(registry, changed)
        self.assertEqual(registry[node["node_id"]]["cpu_cores"], 1)


class WorkerArgumentTests(unittest.TestCase):
    def test_default_manager_address_is_kos_dev(self):
        with patch.object(sys, "argv", ["worker.py"]):
            self.assertEqual(manager_host_from_arguments(), "192.168.252.2")

    def test_optional_argument_selects_the_manager_address(self):
        with patch.object(sys, "argv", ["worker.py", "127.0.0.1"]):
            self.assertEqual(manager_host_from_arguments(), "127.0.0.1")

    def test_extra_arguments_are_rejected(self):
        with patch.object(sys, "argv", ["worker.py", "127.0.0.1", "extra"]):
            with self.assertRaises(SystemExit):
                manager_host_from_arguments()


class ManagerServerTests(unittest.TestCase):
    def setUp(self):
        self.manager = RunningManager()
        self.addCleanup(self.manager.stop)

    def exchange(self, node):
        connection = socket.create_connection(("127.0.0.1", self.manager.port), timeout=2)
        connection.settimeout(2)
        try:
            send_message(connection, registration(node))
            return MessageReader(connection).read_message()
        finally:
            connection.close()

    def test_successful_registration_uses_the_worker_sender(self):
        node = sample_node()
        connection = socket.create_connection(("127.0.0.1", self.manager.port), timeout=2)
        connection.settimeout(2)
        try:
            send_registration(connection, node)
        finally:
            connection.close()
        self.manager.wait_for_handlers(1)[0].join(timeout=2)
        stored = self.manager.snapshot()
        self.assertEqual(stored[node["node_id"]]["hostname"], "kos-worker")
        self.assertEqual(stored[node["node_id"]]["cpu_cores"], 1)

    def test_two_workers_register_one_after_another(self):
        first = sample_node()
        second = sample_node()
        second["hostname"] = "kos-dev"
        self.assertEqual(self.exchange(first)["status"], "accepted")
        self.assertEqual(self.exchange(second)["status"], "accepted")
        stored = self.manager.snapshot()
        self.assertEqual(set(stored), {first["node_id"], second["node_id"]})

    def test_two_workers_can_register_concurrently(self):
        nodes = [sample_node(), sample_node()]
        nodes[1]["hostname"] = "second-worker"
        barrier = threading.Barrier(2)
        results = [None, None]

        def register(index):
            connection = socket.create_connection(("127.0.0.1", self.manager.port), timeout=2)
            connection.settimeout(2)
            try:
                barrier.wait(timeout=2)
                send_message(connection, registration(nodes[index]))
                results[index] = MessageReader(connection).read_message()
            finally:
                connection.close()

        clients = [threading.Thread(target=register, args=(index,)) for index in (0, 1)]
        for client in clients:
            client.start()
        for client in clients:
            client.join(timeout=2)
            self.assertFalse(client.is_alive())
        self.assertEqual([result["status"] for result in results], ["accepted", "accepted"])
        self.assertEqual(len(self.manager.snapshot()), 2)

    def test_concurrent_duplicate_does_not_overwrite(self):
        node = sample_node()
        barrier = threading.Barrier(2)
        results = [None, None]

        def register(index):
            connection = socket.create_connection(("127.0.0.1", self.manager.port), timeout=2)
            connection.settimeout(2)
            try:
                barrier.wait(timeout=2)
                send_message(connection, registration(node))
                results[index] = MessageReader(connection).read_message()
            finally:
                connection.close()

        clients = [threading.Thread(target=register, args=(index,)) for index in (0, 1)]
        for client in clients:
            client.start()
        for client in clients:
            client.join(timeout=2)
        statuses = sorted(result["status"] for result in results)
        self.assertEqual(statuses, ["accepted", "rejected"])
        self.assertEqual(self.manager.snapshot()[node["node_id"]]["cpu_cores"], 1)

    def test_second_registration_of_the_same_node_is_rejected(self):
        node = sample_node()
        changed = dict(node)
        changed["cpu_cores"] = 99
        self.assertEqual(self.exchange(node)["status"], "accepted")
        rejected = self.exchange(changed)
        self.assertEqual(rejected["status"], "rejected")
        self.assertIn("already registered", rejected["reason"])
        self.assertEqual(self.manager.snapshot()[node["node_id"]]["cpu_cores"], 1)

    def test_registry_snapshot_is_a_copy(self):
        node = sample_node()
        self.exchange(node)
        copied = self.manager.snapshot()
        copied[node["node_id"]]["cpu_cores"] = 99
        self.assertEqual(self.manager.snapshot()[node["node_id"]]["cpu_cores"], 1)

    def test_immediate_disconnect_does_not_stop_the_manager(self):
        connection = socket.create_connection(("127.0.0.1", self.manager.port), timeout=2)
        connection.close()
        self.manager.wait_for_handlers(1)[0].join(timeout=2)
        self.assertTrue(self.manager.serve_thread.is_alive())
        self.assertEqual(self.exchange(sample_node())["status"], "accepted")

    def test_malformed_message_is_rejected_and_manager_continues(self):
        connection = socket.create_connection(("127.0.0.1", self.manager.port), timeout=2)
        connection.settimeout(2)
        try:
            connection.sendall(b"{not json}\n")
            reply = MessageReader(connection).read_message()
        finally:
            connection.close()
        self.assertEqual(reply["status"], "rejected")
        self.assertEqual(self.manager.snapshot(), {})
        self.assertEqual(self.exchange(sample_node())["status"], "accepted")

    def test_invalid_registration_is_rejected(self):
        node = sample_node()
        node["node_id"] = "not-a-uuid"
        reply = self.exchange(node)
        self.assertEqual(reply["status"], "rejected")
        self.assertEqual(self.manager.snapshot(), {})

    def test_old_register_request_is_not_a_registration(self):
        connection = socket.create_connection(("127.0.0.1", self.manager.port), timeout=2)
        connection.settimeout(2)
        try:
            send_message(
                connection,
                {"type": "register_request", "protocol_version": 1},
            )
            reply = MessageReader(connection).read_message()
        finally:
            connection.close()
        self.assertEqual(reply["status"], "rejected")
        self.assertEqual(self.manager.snapshot(), {})

    def test_registry_entry_remains_after_the_connection_closes(self):
        node = sample_node()
        self.assertEqual(self.exchange(node)["status"], "accepted")
        self.manager.wait_for_handlers(1)[0].join(timeout=2)
        self.assertIn(node["node_id"], self.manager.snapshot())

    def test_shutdown_releases_the_port_and_keeps_the_record(self):
        node = sample_node()
        self.exchange(node)
        port = self.manager.port
        self.manager.stop()
        self.assertFalse(self.manager.serve_thread.is_alive())
        self.assertFalse(self.manager.health_thread.is_alive())
        for handler in self.manager.handlers:
            self.assertFalse(handler.is_alive())
        self.assertIn(node["node_id"], self.manager.snapshot())
        rebound = open_listening_socket("127.0.0.1", port)
        rebound.close()


class SilentClientTests(unittest.TestCase):
    def test_silent_client_times_out_and_a_later_worker_can_register(self):
        manager = RunningManager(client_timeout=0.2)
        self.addCleanup(manager.stop)
        silent = socket.create_connection(("127.0.0.1", manager.port), timeout=2)
        try:
            handler = manager.wait_for_handlers(1)[0]
            handler.join(timeout=2)
            self.assertFalse(handler.is_alive())
            self.assertEqual(manager.snapshot(), {})
            self.assertTrue(manager.serve_thread.is_alive())
        finally:
            silent.close()

        connection = socket.create_connection(("127.0.0.1", manager.port), timeout=2)
        connection.settimeout(2)
        node = sample_node()
        try:
            send_message(connection, registration(node))
            reply = MessageReader(connection).read_message()
        finally:
            connection.close()
        self.assertEqual(reply["status"], "accepted")
        self.assertIn(node["node_id"], manager.snapshot())


if __name__ == "__main__":
    unittest.main()
