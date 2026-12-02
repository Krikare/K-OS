"""Isolated checks for registration messages, validation, and the node registry."""

import json
import socket
import sys
import threading
import unittest
import uuid
from pathlib import Path


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from protocol import (  # noqa: E402
    MAX_MESSAGE_BYTES,
    MessageReader,
    ProtocolError,
    RegistrationRejected,
    add_node,
    validate_registration,
    validate_register_request,
)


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


class MessageReaderTests(unittest.TestCase):
    def test_partial_message_is_joined(self):
        payload = b'{"type": "register_request", "protocol_version": 1}\n'
        reader = MessageReader(ChunkSocket([payload[:12], payload[12:]]))
        self.assertEqual(
            reader.read_message(),
            {"type": "register_request", "protocol_version": 1},
        )

    def test_two_messages_in_one_read_are_both_kept(self):
        first = {"type": "register_request", "protocol_version": 1}
        second = {"type": "register_ack", "status": "accepted", "node_id": "abc"}
        combined = (json.dumps(first) + "\n" + json.dumps(second) + "\n").encode("utf-8")
        reader = MessageReader(ChunkSocket([combined]))
        self.assertEqual(reader.read_message(), first)
        self.assertEqual(reader.read_message(), second)

    def test_socketpair_delivers_a_split_message(self):
        left, right = socket.socketpair()
        left.settimeout(2)
        reader = MessageReader(left)
        payload = b'{"type": "register_request", "protocol_version": 1}\n'

        def send_rest():
            right.sendall(payload[10:])

        right.sendall(payload[:10])
        threading.Thread(target=send_rest).start()
        try:
            self.assertEqual(reader.read_message()["type"], "register_request")
        finally:
            left.close()
            right.close()

    def test_empty_connection_is_an_error(self):
        reader = MessageReader(ChunkSocket([]))
        with self.assertRaises(ProtocolError):
            reader.read_message()

    def test_incomplete_message_is_an_error(self):
        reader = MessageReader(ChunkSocket([b'{"type": "register_request"']))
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
    def test_register_request_accepts_version_1(self):
        validate_register_request({"type": "register_request", "protocol_version": 1})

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
        message["type"] = "hello"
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


if __name__ == "__main__":
    unittest.main()
