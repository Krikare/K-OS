"""Dynamic resource samples carried on Worker heartbeats."""

import math
import socket
import threading
import unittest
import uuid
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch


import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from manager import (  # noqa: E402
    RESOURCE_STALE_AFTER_SECONDS,
    copy_record,
    resource_stale_notices,
)
from protocol import (  # noqa: E402
    ProtocolError,
    add_node,
    heartbeat_message,
    mark_offline_workers,
    note_heartbeat,
    resources_are_fresh,
    validate_heartbeat,
    validate_resources,
    MessageReader,
    send_message,
)
from resource_monitor import (  # noqa: E402
    prime_cpu_usage_measurement,
    read_cpu_usage_percent,
    read_resource_sample,
)
from test_heartbeat import FakeClock  # noqa: E402
from test_registration import RunningManager, registration, sample_node  # noqa: E402
from worker import (  # noqa: E402
    establish_cpu_baseline,
    heartbeat_message as worker_builds_heartbeat,
    run_worker,
    sample_for_heartbeat,
)


def valid_resources(**overrides):
    """A sample whose RAM percent matches the byte counts."""
    sample = {
        "cpu_percent": 12.5,
        "ram_total_bytes": 1000,
        "ram_available_bytes": 700,
        "ram_percent": 30.0,
        "disk_total_bytes": 10000,
        "disk_free_bytes": 9000,
        "disk_percent": 40.0,
    }
    sample.update(overrides)
    return sample


class ScriptedExchange:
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


class ResourceCollectionTests(unittest.TestCase):
    def test_successful_sample_uses_memory_disk_and_nonblocking_cpu(self):
        memory = SimpleNamespace(total=1000, available=700, percent=30.0)
        disk = SimpleNamespace(total=10000, free=9000, percent=40.0)
        with patch("resource_monitor.read_memory", return_value=memory), patch(
            "resource_monitor.read_disk", return_value=disk
        ), patch("resource_monitor.psutil.cpu_percent", return_value=12.5) as cpu:
            sample = read_resource_sample()
        cpu.assert_called_once_with(interval=None)
        self.assertEqual(sample["cpu_percent"], 12.5)
        self.assertEqual(sample["ram_available_bytes"], 700)
        self.assertEqual(sample["disk_free_bytes"], 9000)
        self.assertEqual(validate_resources(sample)["disk_percent"], 40.0)

    def test_standalone_cpu_reader_still_uses_a_one_second_interval(self):
        with patch("resource_monitor.psutil.cpu_percent", return_value=3.0) as cpu:
            self.assertEqual(read_cpu_usage_percent(), 3.0)
        cpu.assert_called_once_with(interval=1)

    def test_priming_discards_the_first_nonblocking_reading(self):
        readings = iter([0.0, 40.0])

        def cpu_percent(interval=None):
            self.assertIsNone(interval)
            return next(readings)

        memory = SimpleNamespace(total=1000, available=700, percent=30.0)
        disk = SimpleNamespace(total=10000, free=9000, percent=40.0)
        with patch("resource_monitor.psutil.cpu_percent", side_effect=cpu_percent), patch(
            "resource_monitor.read_memory", return_value=memory
        ), patch("resource_monitor.read_disk", return_value=disk):
            prime_cpu_usage_measurement()
            sample = read_resource_sample()
        self.assertEqual(sample["cpu_percent"], 40.0)

    def test_priming_failure_discards_the_next_baseline_reading(self):
        primes = {"count": 0}
        reads = {"count": 0}

        def prime():
            primes["count"] += 1
            if primes["count"] == 1:
                raise OSError("baseline failed")

        def read():
            reads["count"] += 1
            return valid_resources(cpu_percent=0.0)

        ready = establish_cpu_baseline(prime)
        self.assertFalse(ready)
        sample, ready = sample_for_heartbeat(ready, prime, read)
        self.assertIsNone(sample)
        self.assertTrue(ready)
        self.assertEqual(reads["count"], 0)
        sample, ready = sample_for_heartbeat(ready, prime, read)
        self.assertEqual(sample["cpu_percent"], 0.0)
        self.assertTrue(ready)
        self.assertEqual(reads["count"], 1)

    def test_legitimate_zero_cpu_is_sent_after_the_baseline(self):
        sample, ready = sample_for_heartbeat(True, lambda: None, lambda: valid_resources(cpu_percent=0.0))
        self.assertTrue(ready)
        self.assertEqual(sample["cpu_percent"], 0.0)

    def test_memory_failure_omits_the_sample_and_resets_the_baseline(self):
        def read():
            raise OSError("memory unavailable")

        sample, ready = sample_for_heartbeat(True, lambda: None, read)
        self.assertIsNone(sample)
        self.assertFalse(ready)

    def test_disk_failure_omits_the_sample(self):
        def read():
            raise OSError("disk unavailable")

        sample, ready = sample_for_heartbeat(True, lambda: None, read)
        self.assertIsNone(sample)
        self.assertFalse(ready)

    def test_local_validation_failure_omits_the_sample_and_keeps_the_baseline(self):
        sample, ready = sample_for_heartbeat(
            True,
            lambda: None,
            lambda: valid_resources(cpu_percent=150),
        )
        self.assertIsNone(sample)
        self.assertTrue(ready)

    def test_collection_failure_still_sends_heartbeats(self):
        node = sample_node()
        script = ScriptedExchange(
            [
                accepted_register(node["node_id"]),
                {"type": "heartbeat_ack", "status": "accepted", "node_id": node["node_id"]},
                {"type": "heartbeat_ack", "status": "accepted", "node_id": node["node_id"]},
            ]
        )

        def read():
            raise OSError("sensors unavailable")

        def wait(_seconds):
            heartbeats = [message for message in script.sent if message["type"] == "heartbeat"]
            return len(heartbeats) >= 2

        code = run_worker(
            "127.0.0.1",
            5050,
            threading.Event(),
            lambda: node,
            script,
            wait=wait,
            prime_cpu=lambda: None,
            read_sample=read,
        )
        heartbeats = [message for message in script.sent if message["type"] == "heartbeat"]
        self.assertEqual(code, 0)
        self.assertEqual(len(heartbeats), 2)
        self.assertTrue(all("resources" not in message for message in heartbeats))


class ResourceProtocolTests(unittest.TestCase):
    def test_valid_resource_object_is_accepted(self):
        cleaned = validate_resources(valid_resources())
        self.assertEqual(cleaned["ram_available_bytes"], 700)
        self.assertEqual(set(cleaned), set(valid_resources()))

    def test_heartbeat_without_resources_stays_valid(self):
        node_id = str(uuid.uuid4())
        message = heartbeat_message(node_id)
        self.assertNotIn("resources", message)
        self.assertEqual(validate_heartbeat(message), node_id)

    def test_builder_still_accepts_a_node_id_alone(self):
        message = worker_builds_heartbeat(str(uuid.uuid4()))
        self.assertEqual(set(message), {"type", "protocol_version", "node_id"})

    def test_missing_resource_field_is_rejected(self):
        sample = valid_resources()
        del sample["disk_percent"]
        with self.assertRaises(ProtocolError):
            validate_resources(sample)

    def test_partial_resource_object_is_rejected(self):
        with self.assertRaises(ProtocolError):
            validate_heartbeat(
                {
                    "type": "heartbeat",
                    "protocol_version": 1,
                    "node_id": str(uuid.uuid4()),
                    "resources": {"cpu_percent": 1},
                }
            )

    def test_invalid_resource_types_are_rejected(self):
        node_id = str(uuid.uuid4())
        # The builder treats None as "no sample", the same as omitting the argument.
        self.assertNotIn("resources", heartbeat_message(node_id, None))
        for bad in (None, [], "cpu"):
            message = heartbeat_message(node_id)
            message["resources"] = bad
            with self.assertRaises(ProtocolError):
                validate_heartbeat(message)

    def test_percentage_bounds_types_and_non_finite_values_are_rejected(self):
        for value in (-1, 100.1, True, False, "12", float("nan"), float("inf"), float("-inf"), 10**1000):
            with self.assertRaises(ProtocolError):
                validate_resources(valid_resources(cpu_percent=value))

    def test_huge_percentage_does_not_crash_validation(self):
        with self.assertRaises(ProtocolError):
            validate_resources(valid_resources(ram_percent=1e309))

    def test_invalid_byte_counts_are_rejected(self):
        for field, value in (
            ("ram_total_bytes", True),
            ("ram_total_bytes", 1000.0),
            ("ram_total_bytes", "1000"),
            ("ram_total_bytes", 0),
            ("ram_total_bytes", -5),
            ("ram_available_bytes", -1),
            ("disk_total_bytes", 0),
            ("disk_free_bytes", -1),
        ):
            with self.assertRaises(ProtocolError):
                validate_resources(valid_resources(**{field: value}))

    def test_available_ram_and_free_disk_cannot_exceed_capacity(self):
        with self.assertRaises(ProtocolError):
            validate_resources(valid_resources(ram_available_bytes=1001, ram_percent=0))
        with self.assertRaises(ProtocolError):
            validate_resources(valid_resources(disk_free_bytes=10001))

    def test_ram_percent_must_agree_with_available_memory(self):
        with self.assertRaises(ProtocolError):
            validate_resources(valid_resources(ram_percent=10))
        self.assertEqual(validate_resources(valid_resources(ram_percent=30.5))["ram_percent"], 30.5)

    def test_linux_disk_percent_may_differ_from_free_space(self):
        # 10% of the bytes are not free, but psutil can report a higher used
        # percentage when the filesystem reserves blocks.
        cleaned = validate_resources(valid_resources(disk_free_bytes=9000, disk_percent=40.0))
        naive = (10000 - 9000) * 100 / 10000
        self.assertNotEqual(cleaned["disk_percent"], naive)
        self.assertEqual(cleaned["disk_percent"], 40.0)


class ResourceRegistryTests(unittest.TestCase):
    def test_registration_has_no_dynamic_sample(self):
        node = sample_node()
        node["resources"] = valid_resources()
        node["resources_seen"] = 1
        registry = {}
        add_node(registry, node, now=5)
        stored = registry[node["node_id"]]
        self.assertNotIn("resources", stored)
        self.assertNotIn("resources_seen", stored)
        self.assertEqual(stored["status"], "online")
        self.assertFalse(resources_are_fresh(stored, 5, RESOURCE_STALE_AFTER_SECONDS))

    def test_valid_heartbeat_stores_resources_and_resources_seen(self):
        node = sample_node()
        registry = {}
        add_node(registry, node, now=1)
        sample = valid_resources()
        self.assertTrue(note_heartbeat(registry, node["node_id"], 4, sample))
        stored = registry[node["node_id"]]
        self.assertEqual(stored["resources"]["cpu_percent"], 12.5)
        self.assertEqual(stored["resources_seen"], 4)
        self.assertEqual(stored["last_seen"], 4)
        self.assertTrue(resources_are_fresh(stored, 18, RESOURCE_STALE_AFTER_SECONDS))

    def test_later_sample_replaces_the_previous_one(self):
        node = sample_node()
        registry = {}
        add_node(registry, node, now=1)
        note_heartbeat(registry, node["node_id"], 2, valid_resources(cpu_percent=1))
        note_heartbeat(registry, node["node_id"], 6, valid_resources(cpu_percent=9))
        stored = registry[node["node_id"]]
        self.assertEqual(stored["resources"]["cpu_percent"], 9)
        self.assertEqual(stored["resources_seen"], 6)

    def test_plain_heartbeat_preserves_measurements(self):
        node = sample_node()
        registry = {}
        add_node(registry, node, now=1)
        note_heartbeat(registry, node["node_id"], 2, valid_resources())
        note_heartbeat(registry, node["node_id"], 8, None)
        stored = registry[node["node_id"]]
        self.assertEqual(stored["last_seen"], 8)
        self.assertEqual(stored["resources_seen"], 2)
        self.assertEqual(stored["resources"]["cpu_percent"], 12.5)

    def test_older_sample_does_not_move_time_backward(self):
        node = sample_node()
        registry = {}
        add_node(registry, node, now=1)
        note_heartbeat(registry, node["node_id"], 10, valid_resources(cpu_percent=9))
        note_heartbeat(registry, node["node_id"], 4, valid_resources(cpu_percent=1))
        stored = registry[node["node_id"]]
        self.assertEqual(stored["resources_seen"], 10)
        self.assertEqual(stored["resources"]["cpu_percent"], 9)
        self.assertEqual(stored["last_seen"], 10)

    def test_invalid_sample_is_not_applied_by_the_manager(self):
        clock = FakeClock(1)
        manager = RunningManager(clock=clock)
        self.addCleanup(manager.stop)
        node = sample_node()
        self.exchange(manager, registration(node))
        good = heartbeat_message(node["node_id"], valid_resources())
        self.assertEqual(self.exchange(manager, good)["status"], "accepted")
        clock.now = 9
        bad = heartbeat_message(node["node_id"], valid_resources(cpu_percent=150))
        rejected = self.exchange(manager, bad)
        self.assertEqual(rejected["status"], "rejected")
        stored = manager.snapshot()[node["node_id"]]
        self.assertEqual(stored["last_seen"], 1)
        self.assertEqual(stored["resources_seen"], 1)
        self.assertEqual(stored["resources"]["cpu_percent"], 12.5)

    def test_unknown_heartbeat_does_not_store_measurements(self):
        manager = RunningManager()
        self.addCleanup(manager.stop)
        unknown = str(uuid.uuid4())
        reply = self.exchange(manager, heartbeat_message(unknown, valid_resources()))
        self.assertEqual(reply["status"], "unregistered")
        self.assertEqual(manager.snapshot(), {})

    def test_sample_is_fresh_before_the_threshold_and_stale_at_it(self):
        record = {
            "status": "online",
            "resources": valid_resources(),
            "resources_seen": 100,
        }
        self.assertTrue(resources_are_fresh(record, 114, 15))
        self.assertFalse(resources_are_fresh(record, 115, 15))

    def test_online_worker_can_have_stale_measurements(self):
        node = sample_node()
        registry = {}
        add_node(registry, node, now=0)
        note_heartbeat(registry, node["node_id"], 0, valid_resources())
        note_heartbeat(registry, node["node_id"], 100, None)
        stored = registry[node["node_id"]]
        self.assertEqual(stored["status"], "online")
        self.assertFalse(resources_are_fresh(stored, 100, 15))
        self.assertEqual(mark_offline_workers(registry, 100, 15), [])

    def test_offline_worker_keeps_measurements_but_they_are_not_fresh(self):
        node = sample_node()
        registry = {}
        add_node(registry, node, now=0)
        note_heartbeat(registry, node["node_id"], 1, valid_resources())
        mark_offline_workers(registry, 20, 15)
        stored = registry[node["node_id"]]
        self.assertEqual(stored["status"], "offline")
        self.assertEqual(stored["resources"]["cpu_percent"], 12.5)
        self.assertFalse(resources_are_fresh(stored, 20, 15))

    def test_recovery_clears_measurements_until_a_new_sample_arrives(self):
        node = sample_node()
        registry = {}
        add_node(registry, node, now=0)
        note_heartbeat(registry, node["node_id"], 1, valid_resources(cpu_percent=9))
        mark_offline_workers(registry, 20, 15)
        refreshed = dict(node)
        refreshed["cpu_cores"] = 4
        self.assertEqual(add_node(registry, refreshed, now=21), "recovered")
        stored = registry[node["node_id"]]
        self.assertNotIn("resources", stored)
        self.assertEqual(stored["cpu_cores"], 4)
        self.assertEqual(stored["status"], "online")
        note_heartbeat(registry, node["node_id"], 22, valid_resources(cpu_percent=3))
        self.assertEqual(stored["resources"]["cpu_percent"], 3)
        self.assertEqual(stored["resources_seen"], 22)

    def test_stale_notice_is_logged_once_and_is_not_freshness(self):
        node = sample_node()
        registry = {}
        add_node(registry, node, now=0)
        note_heartbeat(registry, node["node_id"], 0, valid_resources())
        logged = set()
        first = resource_stale_notices(registry, 15, 15, logged)
        second = resource_stale_notices(registry, 16, 15, logged)
        self.assertEqual(first, [(node["node_id"], "kos-worker")])
        self.assertEqual(second, [])
        self.assertFalse(resources_are_fresh(registry[node["node_id"]], 16, 15))
        note_heartbeat(registry, node["node_id"], 17, valid_resources())
        self.assertEqual(resource_stale_notices(registry, 17, 15, logged), [])
        self.assertTrue(resources_are_fresh(registry[node["node_id"]], 17, 15))

    def test_snapshot_resource_dict_is_independent(self):
        node = sample_node()
        registry = {}
        lock = threading.Lock()
        add_node(registry, node, now=1)
        note_heartbeat(registry, node["node_id"], 2, valid_resources())
        copied = copy_record(registry[node["node_id"]])
        copied["resources"]["cpu_percent"] = 99
        self.assertEqual(registry[node["node_id"]]["resources"]["cpu_percent"], 12.5)
        from manager import snapshot_registry

        snapshot = snapshot_registry(registry, lock)
        snapshot[node["node_id"]]["resources"]["cpu_percent"] = 80
        self.assertEqual(registry[node["node_id"]]["resources"]["cpu_percent"], 12.5)

    def exchange(self, manager, message):
        connection = socket.create_connection(("127.0.0.1", manager.port), timeout=2)
        connection.settimeout(2)
        try:
            send_message(connection, message)
            return MessageReader(connection).read_message()
        finally:
            connection.close()


class ResourceConcurrencyTests(unittest.TestCase):
    def test_concurrent_updates_keep_the_newest_sample(self):
        node = sample_node()
        registry = {}
        lock = threading.Lock()
        with lock:
            add_node(registry, node, now=0)
        node_id = node["node_id"]
        seen = []

        def apply(stamp):
            with lock:
                note_heartbeat(registry, node_id, stamp, valid_resources(cpu_percent=stamp))
                seen.append(registry[node_id]["resources_seen"])

        threads = [threading.Thread(target=apply, args=(stamp,)) for stamp in reversed(range(30))]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=2)
            self.assertFalse(thread.is_alive())
        self.assertEqual(registry[node_id]["resources_seen"], 29)
        self.assertEqual(registry[node_id]["resources"]["cpu_percent"], 29)
        self.assertEqual(seen, sorted(seen))

    def test_plain_heartbeats_do_not_clear_a_sample_under_contention(self):
        node = sample_node()
        registry = {}
        lock = threading.Lock()
        with lock:
            add_node(registry, node, now=0)
            note_heartbeat(registry, node["node_id"], 1, valid_resources(cpu_percent=4))
        barrier = threading.Barrier(20)

        def plain(stamp):
            barrier.wait(timeout=2)
            with lock:
                note_heartbeat(registry, node["node_id"], stamp, None)

        def measured(stamp):
            barrier.wait(timeout=2)
            with lock:
                note_heartbeat(registry, node["node_id"], stamp, valid_resources(cpu_percent=stamp))

        threads = []
        for stamp in range(2, 12):
            threads.append(threading.Thread(target=plain, args=(stamp,)))
            threads.append(threading.Thread(target=measured, args=(stamp + 100,)))
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=2)
            self.assertFalse(thread.is_alive())
        stored = registry[node["node_id"]]
        self.assertIn("resources", stored)
        self.assertGreaterEqual(stored["resources_seen"], 1)
        self.assertEqual(stored["resources"]["cpu_percent"], stored["resources_seen"])

    def test_health_scan_and_resource_updates_keep_the_record(self):
        node = sample_node()
        registry = {}
        lock = threading.Lock()
        with lock:
            add_node(registry, node, now=0)
        barrier = threading.Barrier(20)

        def beat(stamp):
            barrier.wait(timeout=2)
            with lock:
                note_heartbeat(registry, node["node_id"], stamp, valid_resources(cpu_percent=stamp % 100))

        def scan(stamp):
            barrier.wait(timeout=2)
            with lock:
                mark_offline_workers(registry, stamp, 15)

        threads = []
        for stamp in range(10):
            threads.append(threading.Thread(target=beat, args=(stamp,)))
            threads.append(threading.Thread(target=scan, args=(stamp,)))
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=2)
            self.assertFalse(thread.is_alive())
        stored = registry[node["node_id"]]
        self.assertIn(node["node_id"], registry)
        self.assertLessEqual(stored["resources_seen"], stored["last_seen"])
        self.assertIn(stored["status"], ("online", "offline"))


class ResourceServerTests(unittest.TestCase):
    def exchange(self, manager, message):
        connection = socket.create_connection(("127.0.0.1", manager.port), timeout=2)
        connection.settimeout(2)
        try:
            send_message(connection, message)
            return MessageReader(connection).read_message()
        finally:
            connection.close()

    def test_server_stores_a_sample_and_a_plain_heartbeat_keeps_it(self):
        clock = FakeClock()
        manager = RunningManager(clock=clock)
        self.addCleanup(manager.stop)
        node = sample_node()
        self.exchange(manager, registration(node))
        self.assertNotIn("resources", manager.snapshot()[node["node_id"]])
        clock.now = 3
        reply = self.exchange(manager, heartbeat_message(node["node_id"], valid_resources()))
        self.assertEqual(reply["status"], "accepted")
        clock.now = 6
        plain = self.exchange(manager, heartbeat_message(node["node_id"]))
        self.assertEqual(plain["status"], "accepted")
        stored = manager.snapshot()[node["node_id"]]
        self.assertEqual(stored["last_seen"], 6)
        self.assertEqual(stored["resources_seen"], 3)
        self.assertEqual(stored["resources"]["ram_available_bytes"], 700)
        self.assertTrue(resources_are_fresh(stored, 6, RESOURCE_STALE_AFTER_SECONDS))

    def test_restart_accepts_resources_only_after_registration(self):
        manager = RunningManager()
        node = sample_node()
        self.exchange(manager, registration(node))
        self.exchange(manager, heartbeat_message(node["node_id"], valid_resources()))
        manager.stop()
        restarted = RunningManager()
        self.addCleanup(restarted.stop)
        early = self.exchange(restarted, heartbeat_message(node["node_id"], valid_resources()))
        self.assertEqual(early["status"], "unregistered")
        self.assertEqual(restarted.snapshot(), {})
        self.exchange(restarted, registration(node))
        self.assertNotIn("resources", restarted.snapshot()[node["node_id"]])
        self.exchange(restarted, heartbeat_message(node["node_id"], valid_resources(cpu_percent=8)))
        stored = restarted.snapshot()[node["node_id"]]
        self.assertEqual(stored["resources"]["cpu_percent"], 8)
        self.assertEqual(stored["status"], "online")

    def test_math_nan_is_not_a_finite_age(self):
        record = {"status": "online", "resources": valid_resources(), "resources_seen": 1}
        self.assertFalse(resources_are_fresh(record, math.nan, 15))


if __name__ == "__main__":
    unittest.main()
