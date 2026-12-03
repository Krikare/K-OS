"""Heartbeat, health, recovery, and shutdown checks for Milestone 10."""

import io
import socket
import threading
import time
import unittest
import uuid
from contextlib import redirect_stdout
from pathlib import Path


import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from manager import (  # noqa: E402
    prune_finished_handlers,
    scan_worker_health,
    shutdown_manager,
)
from protocol import (  # noqa: E402
    CODE_ALREADY_ONLINE,
    CODE_INVALID,
    MessageReader,
    ProtocolError,
    add_node,
    heartbeat_message,
    mark_offline_workers,
    note_heartbeat,
    send_message,
    validate_heartbeat,
    validate_heartbeat_ack,
    validate_register_ack,
)
from test_registration import RunningManager, registration, sample_node  # noqa: E402
from worker import LiveExchange, run_worker  # noqa: E402


class FakeClock:
    """A stand-in clock. Tests move `now` instead of waiting."""

    def __init__(self, now=0):
        self.now = now

    def __call__(self):
        return self.now


class ScriptedExchange:
    """Return prepared replies, or raise a prepared network error."""

    def __init__(self, replies):
        self.replies = list(replies)
        self.sent = []

    def __call__(self, message):
        self.sent.append(message)
        if not self.replies:
            raise AssertionError("The Worker sent a message the test did not expect.")
        item = self.replies.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


def accepted_register(node_id):
    return {"type": "register_ack", "status": "accepted", "node_id": node_id}


def accepted_heartbeat(node_id):
    return {"type": "heartbeat_ack", "status": "accepted", "node_id": node_id}


class HeartbeatProtocolTests(unittest.TestCase):
    def test_valid_heartbeat_returns_the_node_id(self):
        node_id = str(uuid.uuid4())
        message = heartbeat_message(node_id)
        self.assertEqual(validate_heartbeat(message), node_id)

    def test_heartbeat_may_not_carry_resource_fields(self):
        node_id = str(uuid.uuid4())
        message = heartbeat_message(node_id)
        self.assertNotIn("cpu_cores", message)
        self.assertNotIn("ram_total_bytes", message)
        message["cpu_cores"] = 99
        message["last_seen"] = 1
        self.assertEqual(validate_heartbeat(message), node_id)

    def test_missing_node_id_is_rejected(self):
        with self.assertRaises(ProtocolError):
            validate_heartbeat({"type": "heartbeat", "protocol_version": 1})

    def test_invalid_uuid_is_rejected(self):
        with self.assertRaises(ProtocolError):
            validate_heartbeat(
                {"type": "heartbeat", "protocol_version": 1, "node_id": "not-a-uuid"}
            )

    def test_unsupported_protocol_version_is_rejected(self):
        with self.assertRaises(ProtocolError):
            validate_heartbeat(
                {"type": "heartbeat", "protocol_version": 2, "node_id": str(uuid.uuid4())}
            )

    def test_boolean_protocol_version_is_rejected(self):
        with self.assertRaises(ProtocolError):
            validate_heartbeat(
                {"type": "heartbeat", "protocol_version": True, "node_id": str(uuid.uuid4())}
            )

    def test_malformed_heartbeat_is_rejected(self):
        with self.assertRaises(ProtocolError):
            validate_heartbeat({"type": "heartbeat"})

    def test_wrong_message_type_is_rejected(self):
        with self.assertRaises(ProtocolError):
            validate_heartbeat(
                {"type": "register", "protocol_version": 1, "node_id": str(uuid.uuid4())}
            )


class HeartbeatAcknowledgementTests(unittest.TestCase):
    def test_accepted_acknowledgement_matches_the_node_id(self):
        node_id = str(uuid.uuid4())
        status = validate_heartbeat_ack(accepted_heartbeat(node_id), node_id)
        self.assertEqual(status, "accepted")

    def test_invalid_heartbeat_acknowledgement_is_rejected(self):
        node_id = str(uuid.uuid4())
        with self.assertRaises(ProtocolError):
            validate_heartbeat_ack({"type": "register_ack", "status": "accepted"}, node_id)
        with self.assertRaises(ProtocolError):
            validate_heartbeat_ack(
                {"type": "heartbeat_ack", "status": "maybe", "node_id": node_id},
                node_id,
            )

    def test_incorrect_acknowledgement_node_id_is_rejected(self):
        node_id = str(uuid.uuid4())
        other = str(uuid.uuid4())
        with self.assertRaises(ProtocolError):
            validate_heartbeat_ack(accepted_heartbeat(other), node_id)
        with self.assertRaises(ProtocolError):
            validate_heartbeat_ack(
                {"type": "heartbeat_ack", "status": "unregistered", "node_id": other},
                node_id,
            )

    def test_rejected_heartbeat_acknowledgement_does_not_need_a_node_id(self):
        status = validate_heartbeat_ack(
            {"type": "heartbeat_ack", "status": "rejected", "reason": "bad"},
            str(uuid.uuid4()),
        )
        self.assertEqual(status, "rejected")

    def test_register_acknowledgement_node_id_must_match(self):
        node_id = str(uuid.uuid4())
        with self.assertRaises(ProtocolError):
            validate_register_ack(accepted_register(str(uuid.uuid4())), node_id)


class RegistryHealthTests(unittest.TestCase):
    def test_registration_initializes_online_status_and_last_seen(self):
        node = sample_node()
        registry = {}
        self.assertEqual(add_node(registry, node, now=42), "accepted")
        stored = registry[node["node_id"]]
        self.assertEqual(stored["status"], "online")
        self.assertEqual(stored["last_seen"], 42)
        self.assertEqual(stored["hostname"], "kos-worker")

    def test_client_supplied_timestamp_does_not_win(self):
        node = sample_node()
        node["last_seen"] = 1
        node["status"] = "offline"
        registry = {}
        add_node(registry, node, now=8)
        stored = registry[node["node_id"]]
        self.assertEqual(stored["last_seen"], 8)
        self.assertEqual(stored["status"], "online")

    def test_known_heartbeat_updates_last_seen_and_keeps_machine_info(self):
        node = sample_node()
        registry = {}
        add_node(registry, node, now=10)
        self.assertTrue(note_heartbeat(registry, node["node_id"], 18))
        stored = registry[node["node_id"]]
        self.assertEqual(stored["last_seen"], 18)
        self.assertEqual(stored["status"], "online")
        self.assertEqual(stored["cpu_cores"], 1)
        self.assertEqual(stored["ram_total_bytes"], 1000)
        self.assertEqual(stored["ip_address"], "192.168.252.3")

    def test_older_heartbeat_does_not_move_last_seen_backward(self):
        node = sample_node()
        registry = {}
        add_node(registry, node, now=10)
        note_heartbeat(registry, node["node_id"], 20)
        note_heartbeat(registry, node["node_id"], 15)
        self.assertEqual(registry[node["node_id"]]["last_seen"], 20)
        self.assertEqual(registry[node["node_id"]]["status"], "online")

    def test_unknown_heartbeat_creates_no_registry_entry(self):
        registry = {}
        self.assertFalse(note_heartbeat(registry, str(uuid.uuid4()), 10))
        self.assertEqual(registry, {})

    def test_worker_stays_online_before_the_threshold(self):
        node = sample_node()
        registry = {}
        add_node(registry, node, now=100)
        changed = mark_offline_workers(registry, now=114, offline_after=15)
        self.assertEqual(changed, [])
        self.assertEqual(registry[node["node_id"]]["status"], "online")

    def test_worker_becomes_offline_at_the_exact_threshold_and_stays_stored(self):
        node = sample_node()
        registry = {}
        add_node(registry, node, now=100)
        changed = mark_offline_workers(registry, now=115, offline_after=15)
        self.assertEqual(changed, [(node["node_id"], "kos-worker")])
        self.assertEqual(registry[node["node_id"]]["status"], "offline")
        self.assertIn(node["node_id"], registry)
        again = mark_offline_workers(registry, now=130, offline_after=15)
        self.assertEqual(again, [])
        self.assertEqual(registry[node["node_id"]]["status"], "offline")

    def test_heartbeat_restores_an_offline_node(self):
        node = sample_node()
        registry = {}
        add_node(registry, node, now=100)
        mark_offline_workers(registry, now=115, offline_after=15)
        self.assertTrue(note_heartbeat(registry, node["node_id"], 120))
        stored = registry[node["node_id"]]
        self.assertEqual(stored["status"], "online")
        self.assertEqual(stored["last_seen"], 120)
        self.assertEqual(stored["hostname"], "kos-worker")

    def test_recovery_registration_refreshes_an_offline_node(self):
        node = sample_node()
        registry = {}
        add_node(registry, node, now=100)
        mark_offline_workers(registry, now=115, offline_after=15)
        refreshed = dict(node)
        refreshed["cpu_cores"] = 4
        refreshed["hostname"] = "kos-worker-again"
        self.assertEqual(add_node(registry, refreshed, now=130), "recovered")
        stored = registry[node["node_id"]]
        self.assertEqual(stored["cpu_cores"], 4)
        self.assertEqual(stored["hostname"], "kos-worker-again")
        self.assertEqual(stored["status"], "online")
        self.assertEqual(stored["last_seen"], 130)

    def test_online_duplicate_registration_is_rejected_without_overwrite(self):
        node = sample_node()
        registry = {}
        add_node(registry, node, now=5)
        changed = dict(node)
        changed["cpu_cores"] = 99
        from protocol import RegistrationRejected

        with self.assertRaises(RegistrationRejected) as caught:
            add_node(registry, changed, now=99)
        self.assertEqual(caught.exception.code, CODE_ALREADY_ONLINE)
        stored = registry[node["node_id"]]
        self.assertEqual(stored["cpu_cores"], 1)
        self.assertEqual(stored["last_seen"], 5)
        self.assertEqual(stored["status"], "online")

    def test_health_scan_uses_the_supplied_clock(self):
        node = sample_node()
        registry = {}
        lock = threading.Lock()
        add_node(registry, node, now=0)
        clock = FakeClock(14)
        self.assertEqual(scan_worker_health(registry, lock, clock, 15), [])
        self.assertEqual(registry[node["node_id"]]["status"], "online")
        clock.now = 15
        changed = scan_worker_health(registry, lock, clock, 15)
        self.assertEqual(len(changed), 1)
        self.assertEqual(registry[node["node_id"]]["status"], "offline")
        self.assertIn(node["node_id"], registry)


class ConcurrencyTests(unittest.TestCase):
    def test_last_seen_never_moves_backward(self):
        node = sample_node()
        registry = {}
        lock = threading.Lock()
        with lock:
            add_node(registry, node, now=0)
        node_id = node["node_id"]
        seen = []
        stamps = list(range(40))

        def apply(stamp):
            with lock:
                note_heartbeat(registry, node_id, stamp)
                seen.append(registry[node_id]["last_seen"])

        threads = [threading.Thread(target=apply, args=(stamp,)) for stamp in reversed(stamps)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=2)
            self.assertFalse(thread.is_alive())
        self.assertEqual(registry[node_id]["last_seen"], 39)
        self.assertEqual(seen, sorted(seen))
        self.assertEqual(registry[node_id]["hostname"], "kos-worker")

    def test_concurrent_heartbeat_and_health_check(self):
        node = sample_node()
        registry = {}
        lock = threading.Lock()
        with lock:
            add_node(registry, node, now=0)
        node_id = node["node_id"]
        seen = []
        barrier = threading.Barrier(40)

        def beat(stamp):
            barrier.wait(timeout=2)
            with lock:
                note_heartbeat(registry, node_id, stamp)
                seen.append(registry[node_id]["last_seen"])

        def scan(stamp):
            barrier.wait(timeout=2)
            with lock:
                mark_offline_workers(registry, stamp, 15)

        threads = []
        for stamp in range(20):
            threads.append(threading.Thread(target=beat, args=(stamp,)))
            threads.append(threading.Thread(target=scan, args=(stamp,)))
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=2)
            self.assertFalse(thread.is_alive())
        self.assertIn(node_id, registry)
        self.assertEqual(registry[node_id]["last_seen"], 19)
        self.assertEqual(seen, sorted(seen))
        self.assertIn(registry[node_id]["status"], ("online", "offline"))
        self.assertEqual(registry[node_id]["cpu_cores"], 1)


class ManagerHeartbeatTests(unittest.TestCase):
    def exchange(self, manager, message):
        connection = socket.create_connection(("127.0.0.1", manager.port), timeout=2)
        connection.settimeout(2)
        try:
            send_message(connection, message)
            return MessageReader(connection).read_message()
        finally:
            connection.close()

    def test_server_heartbeat_updates_last_seen_and_preserves_the_machine(self):
        clock = FakeClock()
        manager = RunningManager(clock=clock)
        self.addCleanup(manager.stop)
        node = sample_node()
        self.assertEqual(self.exchange(manager, registration(node))["status"], "accepted")
        clock.now = 7
        reply = self.exchange(manager, heartbeat_message(node["node_id"]))
        self.assertEqual(reply, accepted_heartbeat(node["node_id"]))
        stored = manager.snapshot()[node["node_id"]]
        self.assertEqual(stored["last_seen"], 7)
        self.assertEqual(stored["status"], "online")
        self.assertEqual(stored["hostname"], "kos-worker")
        self.assertEqual(stored["cpu_cores"], 1)

    def test_server_ignores_a_client_supplied_heartbeat_timestamp(self):
        clock = FakeClock(3)
        manager = RunningManager(clock=clock)
        self.addCleanup(manager.stop)
        node = sample_node()
        self.exchange(manager, registration(node))
        message = heartbeat_message(node["node_id"])
        message["last_seen"] = 1
        self.exchange(manager, message)
        self.assertEqual(manager.snapshot()[node["node_id"]]["last_seen"], 3)

    def test_unknown_server_heartbeat_creates_nothing(self):
        manager = RunningManager()
        self.addCleanup(manager.stop)
        node = sample_node()
        self.exchange(manager, registration(node))
        unknown = str(uuid.uuid4())
        before = manager.snapshot()[node["node_id"]]["last_seen"]
        reply = self.exchange(manager, heartbeat_message(unknown))
        self.assertEqual(reply["type"], "heartbeat_ack")
        self.assertEqual(reply["status"], "unregistered")
        self.assertEqual(reply["node_id"], unknown)
        stored = manager.snapshot()
        self.assertEqual(set(stored), {node["node_id"]})
        self.assertEqual(stored[node["node_id"]]["last_seen"], before)

    def test_invalid_server_heartbeat_is_rejected_and_creates_nothing(self):
        manager = RunningManager()
        self.addCleanup(manager.stop)
        reply = self.exchange(
            manager,
            {"type": "heartbeat", "protocol_version": 1, "node_id": "not-a-uuid"},
        )
        self.assertEqual(reply["type"], "heartbeat_ack")
        self.assertEqual(reply["status"], "rejected")
        self.assertEqual(reply["code"], CODE_INVALID)
        self.assertEqual(manager.snapshot(), {})

    def test_unsupported_heartbeat_version_is_rejected(self):
        manager = RunningManager()
        self.addCleanup(manager.stop)
        reply = self.exchange(
            manager,
            {"type": "heartbeat", "protocol_version": 2, "node_id": str(uuid.uuid4())},
        )
        self.assertEqual(reply["status"], "rejected")
        self.assertEqual(manager.snapshot(), {})

    def test_clock_is_sampled_while_the_registry_lock_is_held(self):
        holder = {}
        mistakes = []

        def clock():
            manager = holder.get("manager")
            if manager is not None and not manager.lock.locked():
                mistakes.append("unlocked")
            return 5

        manager = RunningManager(clock=clock, health_interval=0.05)
        holder["manager"] = manager
        self.addCleanup(manager.stop)
        time.sleep(0.15)
        node = sample_node()
        self.assertEqual(self.exchange(manager, registration(node))["status"], "accepted")
        self.assertEqual(mistakes, [])
        self.assertEqual(manager.snapshot()[node["node_id"]]["last_seen"], 5)

    def test_online_duplicate_from_a_client_does_not_overwrite(self):
        clock = FakeClock()
        manager = RunningManager(clock=clock)
        self.addCleanup(manager.stop)
        node = sample_node()
        self.exchange(manager, registration(node))
        clock.now = 50
        changed = dict(node)
        changed["cpu_cores"] = 99
        rejected = self.exchange(manager, registration(changed))
        self.assertEqual(rejected["status"], "rejected")
        self.assertEqual(rejected["code"], CODE_ALREADY_ONLINE)
        stored = manager.snapshot()[node["node_id"]]
        self.assertEqual(stored["cpu_cores"], 1)
        self.assertEqual(stored["last_seen"], 0)
        self.assertEqual(stored["status"], "online")

    def test_recovery_registration_from_a_client_refreshes_the_record(self):
        clock = FakeClock()
        manager = RunningManager(clock=clock)
        self.addCleanup(manager.stop)
        node = sample_node()
        self.exchange(manager, registration(node))
        with manager.lock:
            manager.registry[node["node_id"]]["status"] = "offline"
        clock.now = 30
        refreshed = dict(node)
        refreshed["cpu_cores"] = 4
        refreshed["hostname"] = "returned-worker"
        reply = self.exchange(manager, registration(refreshed))
        self.assertEqual(reply["status"], "accepted")
        stored = manager.snapshot()[node["node_id"]]
        self.assertEqual(stored["cpu_cores"], 4)
        self.assertEqual(stored["hostname"], "returned-worker")
        self.assertEqual(stored["status"], "online")
        self.assertEqual(stored["last_seen"], 30)

    def test_concurrent_heartbeats_keep_the_machine_record(self):
        manager = RunningManager()
        self.addCleanup(manager.stop)
        node = sample_node()
        self.exchange(manager, registration(node))
        replies = []
        lock = threading.Lock()

        def beat():
            reply = self.exchange(manager, heartbeat_message(node["node_id"]))
            with lock:
                replies.append(reply["status"])

        threads = [threading.Thread(target=beat) for _ in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=2)
            self.assertFalse(thread.is_alive())
        self.assertEqual(replies, ["accepted"] * 8)
        stored = manager.snapshot()[node["node_id"]]
        self.assertEqual(stored["hostname"], "kos-worker")
        self.assertEqual(stored["status"], "online")

    def test_concurrent_recovery_allows_one_winner(self):
        manager = RunningManager()
        self.addCleanup(manager.stop)
        node = sample_node()
        self.exchange(manager, registration(node))
        with manager.lock:
            manager.registry[node["node_id"]]["status"] = "offline"
        nodes = [dict(node), dict(node)]
        nodes[0]["cpu_cores"] = 3
        nodes[1]["cpu_cores"] = 4
        results = [None, None]
        barrier = threading.Barrier(2)

        def recover(index):
            connection = socket.create_connection(("127.0.0.1", manager.port), timeout=2)
            connection.settimeout(2)
            try:
                barrier.wait(timeout=2)
                send_message(connection, registration(nodes[index]))
                results[index] = MessageReader(connection).read_message()
            finally:
                connection.close()

        threads = [threading.Thread(target=recover, args=(index,)) for index in (0, 1)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=2)
            self.assertFalse(thread.is_alive())
        statuses = [result["status"] for result in results]
        self.assertEqual(sorted(statuses), ["accepted", "rejected"])
        winner = nodes[statuses.index("accepted")]["cpu_cores"]
        stored = manager.snapshot()[node["node_id"]]
        self.assertEqual(stored["cpu_cores"], winner)
        self.assertEqual(stored["status"], "online")
        rejected = results[statuses.index("rejected")]
        self.assertEqual(rejected["code"], CODE_ALREADY_ONLINE)

    def test_health_thread_marks_the_worker_offline_and_a_heartbeat_restores_it(self):
        clock = FakeClock()
        manager = RunningManager(clock=clock, offline_after=15, health_interval=0.05)
        self.addCleanup(manager.stop)
        node = sample_node()
        self.exchange(manager, registration(node))
        clock.now = 15
        self.assertTrue(self.wait_until(lambda: manager.snapshot()[node["node_id"]]["status"] == "offline"))
        self.assertIn(node["node_id"], manager.snapshot())
        clock.now = 20
        reply = self.exchange(manager, heartbeat_message(node["node_id"]))
        self.assertEqual(reply["status"], "accepted")
        self.assertTrue(
            self.wait_until(
                lambda: manager.snapshot()[node["node_id"]]["status"] == "online"
                and manager.snapshot()[node["node_id"]]["last_seen"] == 20
            )
        )

    def test_manager_restart_has_an_empty_registry(self):
        manager = RunningManager()
        node = sample_node()
        self.assertEqual(self.exchange(manager, registration(node))["status"], "accepted")
        manager.stop()
        restarted = RunningManager()
        self.addCleanup(restarted.stop)
        reply = self.exchange(restarted, heartbeat_message(node["node_id"]))
        self.assertEqual(reply["status"], "unregistered")
        self.assertEqual(restarted.snapshot(), {})
        self.assertEqual(self.exchange(restarted, registration(node))["status"], "accepted")
        self.assertEqual(restarted.snapshot()[node["node_id"]]["status"], "online")

    def wait_until(self, predicate, timeout=3):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if predicate():
                return True
            time.sleep(0.02)
        return False


class ShutdownTests(unittest.TestCase):
    def test_prune_removes_finished_handlers_and_keeps_live_ones(self):
        release = threading.Event()
        finished = threading.Thread(target=lambda: None)
        finished.start()
        finished.join(timeout=2)
        running = threading.Thread(target=release.wait)
        running.start()
        threads = [finished, running]
        lock = threading.Lock()
        prune_finished_handlers(threads, lock)
        self.assertEqual(threads, [running])
        release.set()
        running.join(timeout=2)

    def test_completed_handler_threads_are_forgotten(self):
        manager = RunningManager()
        self.addCleanup(manager.stop)
        for _ in range(3):
            node = sample_node()
            connection = socket.create_connection(("127.0.0.1", manager.port), timeout=2)
            connection.settimeout(2)
            try:
                send_message(connection, registration(node))
                self.assertEqual(MessageReader(connection).read_message()["status"], "accepted")
            finally:
                connection.close()
        manager.wait_for_handlers(3)
        self.assertFalse(manager.handlers[0].daemon)
        self.assertFalse(manager.health_thread.daemon)
        self.assertTrue(
            self.wait_until(
                lambda: len(manager.handlers) >= 3 and self.live_handler_count(manager) == 0
            )
        )

    def test_shutdown_unblocks_a_silent_client_and_releases_the_port(self):
        manager = RunningManager(client_timeout=30)
        silent = socket.create_connection(("127.0.0.1", manager.port), timeout=2)
        try:
            manager.wait_for_handlers(1)
            started = time.monotonic()
            manager.stop()
            elapsed = time.monotonic() - started
            self.assertLess(elapsed, 3)
            self.assertFalse(manager.serve_thread.is_alive())
            self.assertFalse(manager.health_thread.is_alive())
            self.assertFalse(manager.handlers[0].is_alive())
            self.assert_socket_is_closed(silent)
            self.assert_port_is_free(manager.port)
        finally:
            silent.close()

    def test_shutdown_unblocks_a_partial_client(self):
        manager = RunningManager(client_timeout=30)
        partial = socket.create_connection(("127.0.0.1", manager.port), timeout=2)
        try:
            partial.sendall(b'{"type": "heartbeat"')
            manager.wait_for_handlers(1)
            started = time.monotonic()
            manager.stop()
            self.assertLess(time.monotonic() - started, 3)
            self.assertFalse(manager.handlers[0].is_alive())
            self.assertFalse(manager.health_thread.is_alive())
            self.assert_port_is_free(manager.port)
        finally:
            partial.close()

    def test_shutdown_manager_stops_a_health_thread_without_the_long_wait(self):
        stop_event = threading.Event()
        registry = {}
        lock = threading.Lock()
        from manager import health_monitor

        thread = threading.Thread(
            target=health_monitor,
            args=(registry, lock, stop_event),
            kwargs={"interval": 30, "offline_after": 15, "clock": FakeClock()},
        )
        thread.start()
        time.sleep(0.05)
        started = time.monotonic()
        shutdown_manager(
            stop_event,
            socket.socket(),
            [],
            threading.Lock(),
            set(),
            threading.Lock(),
            health_thread=thread,
            join_timeout=2,
        )
        self.assertLess(time.monotonic() - started, 2)
        self.assertFalse(thread.is_alive())

    def live_handler_count(self, manager):
        with manager.threads_lock:
            return len(manager.threads)

    def wait_until(self, predicate, timeout=3):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if predicate():
                return True
            time.sleep(0.05)
        return False

    def assert_port_is_free(self, port):
        from manager import open_listening_socket

        rebound = open_listening_socket("127.0.0.1", port)
        rebound.close()

    def assert_socket_is_closed(self, connection):
        connection.settimeout(1)
        try:
            data = connection.recv(16)
        except OSError:
            return
        self.assertEqual(data, b"")


class WorkerLifecycleTests(unittest.TestCase):
    def test_worker_retries_registration_when_the_manager_is_unavailable(self):
        node = sample_node()
        reads = {"count": 0}

        def read_record():
            reads["count"] += 1
            return node

        code, script, output = self.run_scripted(
            [ConnectionRefusedError(), accepted_register(node["node_id"])],
            read_record,
            lambda script: not script.replies and script.sent[-1]["type"] == "register",
        )
        self.assertEqual(code, 0)
        self.assertEqual([message["type"] for message in script.sent], ["register", "register"])
        self.assertEqual(reads["count"], 2)
        self.assertIn("Manager unavailable", output)
        self.assertIn("Retrying registration in 5 seconds", output)

    def test_worker_retries_an_already_online_registration(self):
        node = sample_node()
        rejected = {
            "type": "register_ack",
            "status": "rejected",
            "code": CODE_ALREADY_ONLINE,
            "reason": "node_id is already registered and was left unchanged.",
        }
        code, script, _output = self.run_scripted(
            [rejected, accepted_register(node["node_id"])],
            lambda: node,
            lambda script: not script.replies and script.sent[-1]["type"] == "register",
        )
        self.assertEqual(code, 0)
        self.assertEqual([message["type"] for message in script.sent], ["register", "register"])

    def test_worker_stops_on_invalid_registration(self):
        node = sample_node()
        rejected = {
            "type": "register_ack",
            "status": "rejected",
            "code": CODE_INVALID,
            "reason": "Unsupported protocol version.",
        }
        code, script, output = self.run_scripted([rejected], lambda: node, lambda script: False)
        self.assertEqual(code, 1)
        self.assertEqual(len(script.sent), 1)
        self.assertIn("will not be fixed by trying again", output)

    def test_worker_retries_heartbeats_without_registering_again(self):
        node = sample_node()
        reads = {"count": 0}

        def read_record():
            reads["count"] += 1
            return node

        code, script, output = self.run_scripted(
            [
                accepted_register(node["node_id"]),
                ConnectionRefusedError(),
                TimeoutError(),
                accepted_heartbeat(node["node_id"]),
            ],
            read_record,
            lambda script: not script.replies and script.sent[-1]["type"] == "heartbeat",
        )
        self.assertEqual(code, 0)
        self.assertEqual(
            [message["type"] for message in script.sent],
            ["register", "heartbeat", "heartbeat", "heartbeat"],
        )
        self.assertEqual(reads["count"], 1)
        self.assertIn("Retrying heartbeat in 5 seconds", output)
        self.assertNotIn("Registering again", output)

    def test_worker_registers_again_only_after_unregistered(self):
        node = sample_node()
        reads = {"count": 0}

        def read_record():
            reads["count"] += 1
            return dict(node)

        code, script, output = self.run_scripted(
            [
                accepted_register(node["node_id"]),
                ConnectionRefusedError(),
                accepted_heartbeat(node["node_id"]),
                {
                    "type": "heartbeat_ack",
                    "status": "unregistered",
                    "node_id": node["node_id"],
                },
                accepted_register(node["node_id"]),
            ],
            read_record,
            lambda script: not script.replies and len(script.sent) >= 5,
        )
        self.assertEqual(code, 0)
        self.assertEqual(
            [message["type"] for message in script.sent],
            ["register", "heartbeat", "heartbeat", "heartbeat", "register"],
        )
        self.assertEqual(reads["count"], 2)
        self.assertIn("Node is unregistered", output)
        self.assertIn("Registering again", output)
        self.assertIn("Heartbeat acknowledged", output)

    def test_worker_stops_when_a_heartbeat_is_rejected(self):
        node = sample_node()
        code, script, output = self.run_scripted(
            [
                accepted_register(node["node_id"]),
                {"type": "heartbeat_ack", "status": "rejected", "reason": "bad heartbeat"},
            ],
            lambda: node,
            lambda script: False,
        )
        self.assertEqual(code, 1)
        self.assertEqual([message["type"] for message in script.sent], ["register", "heartbeat"])
        self.assertIn("Heartbeat rejected", output)
        self.assertNotIn("Registering again", output)

    def test_worker_stops_when_the_acknowledgement_node_id_does_not_match(self):
        node = sample_node()
        code, script, output = self.run_scripted(
            [
                accepted_register(node["node_id"]),
                accepted_heartbeat(str(uuid.uuid4())),
            ],
            lambda: node,
            lambda script: False,
        )
        self.assertEqual(code, 1)
        self.assertEqual([message["type"] for message in script.sent], ["register", "heartbeat"])
        self.assertIn("did not match", output)

    def test_live_worker_heartbeats_and_reregisters_after_the_record_disappears(self):
        manager = RunningManager()
        self.addCleanup(manager.stop)
        node = sample_node()
        stop_event = threading.Event()
        exchange = LiveExchange("127.0.0.1", manager.port, 2, stop_event)
        result = {}

        def target():
            try:
                result["code"] = run_worker(
                    "127.0.0.1",
                    manager.port,
                    stop_event,
                    lambda: dict(node),
                    exchange,
                    heartbeat_interval=0.05,
                    retry_interval=0.05,
                )
            except Exception as error:
                result["error"] = error

        thread = threading.Thread(target=target)
        thread.start()
        self.addCleanup(lambda: self.stop_worker(stop_event, exchange, thread))
        self.assertTrue(self.wait_until(lambda: node["node_id"] in manager.snapshot()))
        first_seen = manager.snapshot()[node["node_id"]]["last_seen"]
        self.assertTrue(
            self.wait_until(lambda: manager.snapshot()[node["node_id"]]["last_seen"] > first_seen)
        )
        with manager.lock:
            del manager.registry[node["node_id"]]
        self.assertTrue(self.wait_until(lambda: node["node_id"] in manager.snapshot()))
        self.assertEqual(manager.snapshot()[node["node_id"]]["status"], "online")
        self.assertEqual(manager.snapshot()[node["node_id"]]["hostname"], "kos-worker")
        stop_event.set()
        exchange.close()
        thread.join(timeout=2)
        self.assertFalse(thread.is_alive())
        self.assertIsNone(result.get("error"))
        self.assertEqual(result["code"], 0)

    def run_scripted(self, replies, read_record, stop_when):
        script = ScriptedExchange(replies)
        stop_event = threading.Event()
        result = {}
        output = io.StringIO()

        def wait(_seconds):
            return stop_when(script)

        def target():
            try:
                result["code"] = run_worker(
                    "127.0.0.1",
                    5050,
                    stop_event,
                    read_record,
                    script,
                    wait=wait,
                )
            except Exception as error:
                result["error"] = error

        thread = threading.Thread(target=target)
        with redirect_stdout(output):
            thread.start()
            thread.join(timeout=2)
        self.assertFalse(thread.is_alive(), "The scripted Worker did not stop.")
        self.assertIsNone(result.get("error"))
        return result["code"], script, output.getvalue()

    def stop_worker(self, stop_event, exchange, thread):
        stop_event.set()
        exchange.close()
        thread.join(timeout=2)

    def wait_until(self, predicate, timeout=3):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if predicate():
                return True
            time.sleep(0.02)
        return False


if __name__ == "__main__":
    unittest.main()
