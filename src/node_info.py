"""Identify the computer running KOS and report its saved node ID."""

import os
import socket
import uuid
from pathlib import Path

import psutil

from resource_monitor import format_gibibytes, read_memory, read_operating_system


DATA_DIRECTORY = Path.home() / ".kos"
NODE_ID_PATH = DATA_DIRECTORY / "node_id"


def load_or_create_node_id():
    """Return this computer's node ID, creating and saving it on the first run."""
    try:
        DATA_DIRECTORY.mkdir(parents=True, exist_ok=True)
    except OSError as error:
        print(f"Could not create the KOS data directory {DATA_DIRECTORY}: {error}")
        raise SystemExit(1)

    if NODE_ID_PATH.exists():
        return read_saved_node_id()

    node_id = str(uuid.uuid4())
    try:
        with NODE_ID_PATH.open("x", encoding="utf-8") as node_id_file:
            node_id_file.write(node_id + "\n")
    except FileExistsError:
        return read_saved_node_id()
    except OSError as error:
        print(f"Could not save the node ID to {NODE_ID_PATH}: {error}")
        raise SystemExit(1)
    return node_id


def read_saved_node_id():
    """Read the node ID that an earlier run stored for this computer."""
    try:
        saved_text = NODE_ID_PATH.read_text(encoding="utf-8").strip()
    except OSError as error:
        print(f"Could not read the node ID from {NODE_ID_PATH}: {error}")
        raise SystemExit(1)

    try:
        return str(uuid.UUID(saved_text))
    except ValueError:
        print(f"The saved node ID in {NODE_ID_PATH} is not a valid UUID.")
        raise SystemExit(1)


def read_hostname():
    """Return the name this operating system uses for itself."""
    return socket.gethostname()


def read_default_route_interface():
    """Return the network interface the kernel uses for its default route."""
    route_path = Path("/proc/net/route")
    try:
        lines = route_path.read_text(encoding="utf-8").splitlines()
    except OSError:
        return None

    chosen_interface = None
    lowest_metric = None
    for line in lines[1:]:
        fields = line.split()
        if len(fields) < 7 or fields[1] != "00000000":
            continue
        try:
            metric = int(fields[6])
        except ValueError:
            continue
        if lowest_metric is None or metric < lowest_metric:
            chosen_interface = fields[0]
            lowest_metric = metric
    return chosen_interface


def ipv4_address_for(addresses):
    """Return the first usable IPv4 address from one interface."""
    link_local_address = None
    for address in addresses:
        if address.family != socket.AF_INET:
            continue
        ip_address = address.address
        if ip_address.startswith("127."):
            continue
        if ip_address.startswith("169.254."):
            link_local_address = ip_address
            continue
        return ip_address
    return link_local_address


def read_local_ip_address():
    """Return the interface name and local IPv4 address for this computer."""
    addresses_by_interface = psutil.net_if_addrs()
    interface_name = read_default_route_interface()
    if interface_name is not None:
        ip_address = ipv4_address_for(addresses_by_interface.get(interface_name, []))
        if ip_address is not None:
            return interface_name, ip_address

    for name, addresses in addresses_by_interface.items():
        if name == "lo":
            continue
        ip_address = ipv4_address_for(addresses)
        if ip_address is not None:
            return name, ip_address
    return None, None


def read_cpu_core_count():
    """Return the number of logical CPU cores."""
    core_count = os.cpu_count()
    if core_count is None:
        raise OSError("The operating system did not report a CPU core count.")
    return core_count


def read_node_record():
    """Return this computer's identity and resources as one dictionary.

    RAM is reported in bytes. The node ID still comes from ~/.kos/node_id.
    """
    node_id = load_or_create_node_id()
    hostname = read_hostname()
    _interface_name, ip_address = read_local_ip_address()
    if not isinstance(hostname, str) or hostname.strip() == "":
        raise OSError("This computer did not report a hostname.")
    if not isinstance(ip_address, str) or ip_address.strip() == "":
        raise OSError("This computer has no usable IPv4 address.")

    memory = read_memory()
    operating_system = read_operating_system()
    for field in ("system", "release", "architecture"):
        value = operating_system.get(field)
        if not isinstance(value, str) or value.strip() == "":
            raise OSError(f"The operating system did not report {field}.")
    if type(memory.total) is not int or memory.total <= 0:
        raise OSError("The operating system did not report total RAM.")
    if type(memory.available) is not int or memory.available < 0:
        raise OSError("The operating system did not report available RAM.")

    return {
        "node_id": node_id,
        "hostname": hostname,
        "ip_address": ip_address,
        "cpu_cores": read_cpu_core_count(),
        "ram_total_bytes": memory.total,
        "ram_available_bytes": memory.available,
        "os": operating_system["system"],
        "os_release": operating_system["release"],
        "architecture": operating_system["architecture"],
    }


def show_identity():
    node_id = load_or_create_node_id()
    hostname = read_hostname()
    interface_name, ip_address = read_local_ip_address()
    core_count = read_cpu_core_count()
    memory = read_memory()
    operating_system = read_operating_system()

    print("KOS node identity")
    print(f"Node ID: {node_id}")
    print(f"Node ID file: {NODE_ID_PATH}")
    print(f"Hostname: {hostname}")
    if ip_address is None:
        print("Local IP address: unavailable")
    else:
        print(f"Local IP address: {ip_address}")
        print(f"Network interface: {interface_name}")
    print(f"CPU cores: {core_count}")
    print(f"RAM total: {format_gibibytes(memory.total)}")
    print(f"Operating system: {operating_system['system']}")
    print(f"OS release: {operating_system['release']}")
    print(f"Architecture: {operating_system['architecture']}")

    if ip_address is None:
        raise SystemExit(1)


def main():
    try:
        show_identity()
    except (psutil.Error, OSError) as error:
        print(f"Could not read node information: {error}")
        raise SystemExit(1)


if __name__ == "__main__":
    main()
