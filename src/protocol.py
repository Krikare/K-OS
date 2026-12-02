"""Newline-delimited JSON messages for one Manager and Worker conversation.

TCP can deliver a message in pieces, or deliver two messages in one read.
MessageReader keeps the extra bytes so the next read starts where the last
line ended.
"""

import json
import uuid


PROTOCOL_VERSION = 1
MAX_MESSAGE_BYTES = 64 * 1024

NODE_FIELDS = (
    "node_id",
    "hostname",
    "ip_address",
    "cpu_cores",
    "ram_total_bytes",
    "ram_available_bytes",
    "os",
    "os_release",
    "architecture",
)


class ProtocolError(Exception):
    """A message arrived, but it does not follow the registration protocol."""


class RegistrationRejected(Exception):
    """The registration was understood and refused. The registry is unchanged."""


def send_message(connection, message):
    """Send one JSON object followed by a newline."""
    if not isinstance(message, dict):
        raise ProtocolError("A message must be a JSON object.")
    encoded = (json.dumps(message) + "\n").encode("utf-8")
    if len(encoded) > MAX_MESSAGE_BYTES:
        raise ProtocolError("The message is larger than 64 KB.")
    connection.sendall(encoded)


def rejection_message(reason):
    """Build the reply that tells the other program why registration stopped."""
    return {
        "type": "register_ack",
        "status": "rejected",
        "reason": reason,
    }


def acceptance_message(node_id):
    """Build the reply that tells the Worker its registration was stored."""
    return {
        "type": "register_ack",
        "status": "accepted",
        "node_id": node_id,
    }


class MessageReader:
    """Read one JSON line at a time from a TCP connection."""

    def __init__(self, connection):
        self.connection = connection
        self.buffer = bytearray()

    def read_message(self):
        """Return the next JSON object. Leftover bytes stay in the buffer."""
        while True:
            newline_at = self.buffer.find(b"\n")
            if newline_at != -1:
                break
            if len(self.buffer) > MAX_MESSAGE_BYTES:
                raise ProtocolError("The message is larger than 64 KB.")
            chunk = self._receive_chunk()
            self.buffer.extend(chunk)

        if newline_at > MAX_MESSAGE_BYTES:
            raise ProtocolError("The message is larger than 64 KB.")

        line = bytes(self.buffer[:newline_at])
        # Drop the line and its newline. Anything after it belongs to the next message.
        del self.buffer[: newline_at + 1]
        return decode_message(line)

    def _receive_chunk(self):
        try:
            chunk = self.connection.recv(4096)
        except TimeoutError:
            raise ProtocolError("The other program did not send a complete message in time.")
        if chunk == b"":
            if self.buffer:
                raise ProtocolError("The connection closed before the message was complete.")
            raise ProtocolError("The connection closed before a message arrived.")
        return chunk


def decode_message(line):
    """Turn one line of bytes into a JSON object."""
    try:
        text = line.decode("utf-8")
    except UnicodeDecodeError:
        raise ProtocolError("The message was not valid UTF-8 text.")
    try:
        message = json.loads(text)
    except json.JSONDecodeError:
        raise ProtocolError("The message was not valid JSON.")
    if not isinstance(message, dict):
        raise ProtocolError("The message was not a JSON object.")
    return message


def validate_register_request(message):
    """Check the Manager's first message before the Worker collects its facts."""
    if not isinstance(message, dict):
        raise ProtocolError("The message was not a JSON object.")
    if message.get("type") != "register_request":
        raise ProtocolError("The first message must have type register_request.")
    _require_supported_version(message)


def validate_registration(message):
    """Check a Worker registration. Return the node dictionary when it is valid.

    This checks the shape of the data. It does not prove who the Worker is.
    """
    if not isinstance(message, dict):
        raise ProtocolError("The message was not a JSON object.")
    if message.get("type") != "register":
        raise ProtocolError("The registration message must have type register.")
    _require_supported_version(message)

    node = message.get("node")
    if not isinstance(node, dict):
        raise ProtocolError("node must be a JSON object.")

    node_id = _require_text(node, "node_id")
    try:
        uuid.UUID(node_id)
    except (ValueError, AttributeError):
        raise ProtocolError("node_id is not a valid UUID.")

    _require_text(node, "hostname")
    _require_text(node, "ip_address")
    _require_int(node, "cpu_cores", minimum=1)
    ram_total = _require_int(node, "ram_total_bytes", minimum=1)
    ram_available = _require_int(node, "ram_available_bytes", minimum=0)
    if ram_available > ram_total:
        raise ProtocolError("ram_available_bytes must not exceed ram_total_bytes.")
    _require_text(node, "os")
    _require_text(node, "os_release")
    _require_text(node, "architecture")

    missing = [field for field in NODE_FIELDS if field not in node]
    if missing:
        raise ProtocolError("The registration is missing: " + ", ".join(missing))
    return node


def add_node(registry, node):
    """Store one accepted node. An existing node_id is left unchanged."""
    node_id = node["node_id"]
    if node_id in registry:
        raise RegistrationRejected(
            f"node_id {node_id} is already registered and was left unchanged."
        )
    registry[node_id] = dict(node)


def _require_supported_version(message):
    version = message.get("protocol_version")
    # type() is used because True and False are integers in Python.
    if type(version) is not int or version != PROTOCOL_VERSION:
        raise ProtocolError(
            f"Unsupported protocol version. This program supports version {PROTOCOL_VERSION}."
        )


def _require_text(node, field):
    value = node.get(field)
    if not isinstance(value, str) or value.strip() == "":
        raise ProtocolError(f"{field} must be a non-empty string.")
    return value


def _require_int(node, field, minimum):
    value = node.get(field)
    if type(value) is not int or value < minimum:
        raise ProtocolError(f"{field} must be an integer of at least {minimum}.")
    return value
