"""Newline-delimited JSON messages for registration and heartbeats.

The Worker sends one request. The Manager replies with one acknowledgement.
TCP can deliver one message in pieces, or two messages in one read.
MessageReader keeps the extra bytes so the next read starts where the last
line ended.

Registration and heartbeat checks look at the shape of the data. They do not
prove who the sender is. Knowing a node ID is enough to refresh that record.
"""

import json
import math
import time
import uuid


PROTOCOL_VERSION = 1
MAX_MESSAGE_BYTES = 64 * 1024

# Machine-readable reasons. The Worker uses these to decide whether to retry.
CODE_ALREADY_ONLINE = "already_online"
CODE_INVALID = "invalid"

STATUS_ONLINE = "online"
STATUS_OFFLINE = "offline"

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
    """A message arrived, but it does not follow the protocol."""


class RegistrationRejected(Exception):
    """The registration was understood and refused. The registry is unchanged."""

    def __init__(self, reason, code=CODE_ALREADY_ONLINE):
        super().__init__(reason)
        self.code = code


def send_message(connection, message):
    """Send one JSON object followed by a newline."""
    if not isinstance(message, dict):
        raise ProtocolError("A message must be a JSON object.")
    encoded = (json.dumps(message) + "\n").encode("utf-8")
    if len(encoded) > MAX_MESSAGE_BYTES:
        raise ProtocolError("The message is larger than 64 KB.")
    connection.sendall(encoded)


def rejection_message(reason, code=CODE_INVALID):
    """Build the reply that tells the Worker why registration stopped."""
    return {
        "type": "register_ack",
        "status": "rejected",
        "reason": reason,
        "code": code,
    }


def acceptance_message(node_id):
    """Build the reply that tells the Worker its registration was stored."""
    return {
        "type": "register_ack",
        "status": "accepted",
        "node_id": node_id,
    }


def registration_message(node):
    """Build the Worker registration request."""
    return {
        "type": "register",
        "protocol_version": PROTOCOL_VERSION,
        "node": node,
    }


RESOURCE_FIELDS = (
    "cpu_percent",
    "ram_total_bytes",
    "ram_available_bytes",
    "ram_percent",
    "disk_total_bytes",
    "disk_free_bytes",
    "disk_percent",
)

# ram_percent may differ slightly from the byte ratio because of rounding.
RAM_PERCENT_TOLERANCE = 1.0


def heartbeat_message(node_id, resources=None):
    """Build a heartbeat. Resources are optional and carry the latest sample."""
    message = {
        "type": "heartbeat",
        "protocol_version": PROTOCOL_VERSION,
        "node_id": node_id,
    }
    if resources is not None:
        message["resources"] = resources
    return message


def heartbeat_acceptance_message(node_id):
    """Tell a known Worker that its heartbeat was recorded."""
    return {
        "type": "heartbeat_ack",
        "status": "accepted",
        "node_id": node_id,
    }


def heartbeat_unregistered_message(node_id):
    """Tell the Worker the Manager has no record for this node ID."""
    return {
        "type": "heartbeat_ack",
        "status": "unregistered",
        "node_id": node_id,
    }


def heartbeat_rejection_message(reason):
    """Tell the Worker the heartbeat itself was invalid."""
    return {
        "type": "heartbeat_ack",
        "status": "rejected",
        "reason": reason,
        "code": CODE_INVALID,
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
    _require_uuid(node_id)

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


def validate_heartbeat(message):
    """Check a heartbeat. Return the node ID when the message is valid.

    resources may be absent. When it is present, it must be a complete valid
    sample. The Manager records its own time when it accepts the message.
    """
    if not isinstance(message, dict):
        raise ProtocolError("The message was not a JSON object.")
    if message.get("type") != "heartbeat":
        raise ProtocolError("The heartbeat message must have type heartbeat.")
    _require_supported_version(message)
    node_id = _require_text(message, "node_id")
    _require_uuid(node_id)
    resources_from_heartbeat(message)
    return node_id


def resources_from_heartbeat(message):
    """Return a copy of a valid sample, or None when the heartbeat has none."""
    if "resources" not in message:
        return None
    return validate_resources(message.get("resources"))


def validate_resources(resources):
    """Check one complete resource sample and return an independent copy.

    disk_percent is psutil's own figure. It is not compared with
    (total - free) / total, because Linux can reserve blocks that psutil's
    free count does not include.
    """
    if not isinstance(resources, dict):
        raise ProtocolError("resources must be a JSON object.")
    missing = [field for field in RESOURCE_FIELDS if field not in resources]
    if missing:
        raise ProtocolError("The resource sample is missing: " + ", ".join(missing))

    ram_total = _require_int(resources, "ram_total_bytes", minimum=1)
    ram_available = _require_int(resources, "ram_available_bytes", minimum=0)
    if ram_available > ram_total:
        raise ProtocolError("ram_available_bytes must not exceed ram_total_bytes.")
    disk_total = _require_int(resources, "disk_total_bytes", minimum=1)
    disk_free = _require_int(resources, "disk_free_bytes", minimum=0)
    if disk_free > disk_total:
        raise ProtocolError("disk_free_bytes must not exceed disk_total_bytes.")

    cpu_percent = _require_percent(resources, "cpu_percent")
    ram_percent = _require_percent(resources, "ram_percent")
    disk_percent = _require_percent(resources, "disk_percent")
    try:
        expected_ram_percent = (ram_total - ram_available) * 100 / ram_total
        ram_percent_matches = (
            math.isfinite(expected_ram_percent)
            and abs(ram_percent - expected_ram_percent) <= RAM_PERCENT_TOLERANCE
        )
    except (OverflowError, ValueError):
        ram_percent_matches = False
    if not ram_percent_matches:
        raise ProtocolError("ram_percent does not match the available RAM.")

    return {
        "cpu_percent": cpu_percent,
        "ram_total_bytes": ram_total,
        "ram_available_bytes": ram_available,
        "ram_percent": ram_percent,
        "disk_total_bytes": disk_total,
        "disk_free_bytes": disk_free,
        "disk_percent": disk_percent,
    }


def resources_are_fresh(record, now, stale_after):
    """Return whether this node's sample is recent enough to trust.

    Online, a stored sample, and an age below stale_after are all required.
    At exactly stale_after seconds the sample is stale. This does not look at
    log-only bookkeeping.
    """
    if not isinstance(record, dict) or record.get("status") != STATUS_ONLINE:
        return False
    if not isinstance(record.get("resources"), dict):
        return False
    seen = record.get("resources_seen")
    if type(seen) not in (int, float) or isinstance(seen, bool):
        return False
    if not math.isfinite(now) or not math.isfinite(seen):
        return False
    return (now - seen) < stale_after


def validate_register_ack(message, node_id):
    """Check a registration reply. Return accepted or rejected."""
    if not isinstance(message, dict) or message.get("type") != "register_ack":
        raise ProtocolError("The reply was not a registration acknowledgement.")
    status = message.get("status")
    if status not in ("accepted", "rejected"):
        raise ProtocolError(f"The Manager returned an unknown status: {status}")
    if status == "accepted" and message.get("node_id") != node_id:
        raise ProtocolError("The acknowledgement node ID did not match this Worker.")
    return status


def validate_heartbeat_ack(message, node_id):
    """Check a heartbeat reply. Return accepted, unregistered, or rejected."""
    if not isinstance(message, dict) or message.get("type") != "heartbeat_ack":
        raise ProtocolError("The reply was not a heartbeat acknowledgement.")
    status = message.get("status")
    if status not in ("accepted", "unregistered", "rejected"):
        raise ProtocolError(f"The Manager returned an unknown status: {status}")
    if status in ("accepted", "unregistered") and message.get("node_id") != node_id:
        raise ProtocolError("The acknowledgement node ID did not match this Worker.")
    return status


def add_node(registry, node, now=None):
    """Store a registration. The caller must hold the registry lock when shared.

    An online node ID is left unchanged. An offline node ID is replaced with
    the new record and marked online. That replacement is recovery, not a new
    identity, and it is not authentication.
    """
    if now is None:
        now = time.monotonic()
    node_id = node["node_id"]
    existing = registry.get(node_id)
    if existing is not None and existing.get("status") != STATUS_OFFLINE:
        raise RegistrationRejected(
            f"node_id {node_id} is already registered and was left unchanged.",
            code=CODE_ALREADY_ONLINE,
        )
    record = dict(node)
    # A registration is not a dynamic sample, even if the client added one.
    record.pop("resources", None)
    record.pop("resources_seen", None)
    # The Manager's clock wins, even if the client included its own timestamp.
    record["last_seen"] = now
    record["status"] = STATUS_ONLINE
    registry[node_id] = record
    if existing is None:
        return "accepted"
    return "recovered"


def note_heartbeat(registry, node_id, now, resources=None):
    """Refresh a known node. Unknown IDs are not added.

    last_seen and resources_seen never move backward. A heartbeat without
    resources leaves the previous sample in place. The caller must hold the
    registry lock and should sample monotonic time while holding that lock.
    """
    record = registry.get(node_id)
    if record is None:
        return False
    last_seen = record.get("last_seen")
    if _time_is_missing_or_older(last_seen, now):
        record["last_seen"] = now
    record["status"] = STATUS_ONLINE
    if resources is not None:
        resources_seen = record.get("resources_seen")
        if _time_is_missing_or_older(resources_seen, now):
            record["resources"] = dict(resources)
            record["resources_seen"] = now
    return True


def _time_is_missing_or_older(previous, now):
    if isinstance(previous, bool) or type(previous) not in (int, float):
        return True
    return now >= previous


def mark_offline_workers(registry, now, offline_after):
    """Mark workers offline when now - last_seen is at least offline_after.

    Offline records stay in the registry. Returns (node_id, hostname) pairs
    that changed during this call, so the same offline state is not logged
    again. The caller must hold the registry lock.
    """
    changed = []
    for node_id, record in registry.items():
        if record.get("status") != STATUS_ONLINE:
            continue
        last_seen = record.get("last_seen")
        if type(last_seen) not in (int, float):
            continue
        if now - last_seen >= offline_after:
            record["status"] = STATUS_OFFLINE
            changed.append((node_id, record.get("hostname", node_id)))
    return changed


def _require_supported_version(message):
    version = message.get("protocol_version")
    # type() is used because True and False are integers in Python.
    if type(version) is not int or version != PROTOCOL_VERSION:
        raise ProtocolError(
            f"Unsupported protocol version. This program supports version {PROTOCOL_VERSION}."
        )


def _require_uuid(node_id):
    try:
        uuid.UUID(node_id)
    except (ValueError, AttributeError, TypeError):
        raise ProtocolError("node_id is not a valid UUID.")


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


def _require_percent(data, field):
    value = data.get(field)
    if isinstance(value, bool) or type(value) not in (int, float):
        raise ProtocolError(f"{field} must be a number from 0 through 100.")
    try:
        finite = math.isfinite(value)
    except (OverflowError, ValueError):
        finite = False
    if not finite or value < 0 or value > 100:
        raise ProtocolError(f"{field} must be a finite number from 0 through 100.")
    return value
