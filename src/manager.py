"""Connect to one worker and register it in memory."""

import socket
import sys

from protocol import (
    PROTOCOL_VERSION,
    MessageReader,
    ProtocolError,
    RegistrationRejected,
    acceptance_message,
    add_node,
    rejection_message,
    send_message,
    validate_registration,
)
from resource_monitor import format_gibibytes


DEFAULT_HOST = "192.168.252.3"
PORT = 5050

# This registry lives only until the Manager process exits.
node_registry = {}


def worker_host_from_arguments():
    """Return the worker address. An extra argument selects a different worker."""
    if len(sys.argv) == 1:
        return DEFAULT_HOST
    if len(sys.argv) == 2:
        return sys.argv[1]
    print("Usage: python3 src/manager.py [worker-address]")
    raise SystemExit(1)


def register_worker(connection, registry):
    """Ask the Worker to register, then store it when the data is valid."""
    send_message(
        connection,
        {
            "type": "register_request",
            "protocol_version": PROTOCOL_VERSION,
        },
    )
    reader = MessageReader(connection)
    try:
        message = reader.read_message()
        node = validate_registration(message)
        add_node(registry, node)
    except (ProtocolError, RegistrationRejected) as error:
        send_rejection(connection, str(error))
        raise SystemExit(1)

    send_message(connection, acceptance_message(node["node_id"]))
    print_registration_report(node)


def send_rejection(connection, reason):
    """Tell the Worker the registration was refused, when the socket still works."""
    print("Registration rejected")
    print(f"Reason: {reason}")
    try:
        send_message(connection, rejection_message(reason))
    except (OSError, ProtocolError):
        print("The rejection could not be sent because the connection had closed.")


def print_registration_report(node):
    """Print the stored registration in a form that is easy to read."""
    print("Registration accepted")
    print(f"Node ID: {node['node_id']}")
    print(f"Hostname: {node['hostname']}")
    print(f"IP address: {node['ip_address']}")
    print(f"CPU cores: {node['cpu_cores']}")
    print(f"RAM total: {format_gibibytes(node['ram_total_bytes'])}")
    print(f"RAM available: {format_gibibytes(node['ram_available_bytes'])}")
    print(f"Operating system: {node['os']}")
    print(f"OS release: {node['os_release']}")
    print(f"Architecture: {node['architecture']}")


def main():
    worker_host = worker_host_from_arguments()
    print("KOS manager")
    client_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    client_socket.settimeout(5)
    try:
        client_socket.connect((worker_host, PORT))
        print(f"Connected to {worker_host}:{PORT}")
        register_worker(client_socket, node_registry)
    except KeyboardInterrupt:
        print("\nManager stopped.")
    except ConnectionRefusedError:
        print(f"Could not connect to {worker_host}:{PORT}.")
        print("Start the worker first, on the worker machine:")
        print("python3 src/worker.py")
        raise SystemExit(1)
    except TimeoutError:
        print("The worker did not answer within 5 seconds.")
        raise SystemExit(1)
    except ProtocolError as error:
        print(f"Registration failed: {error}")
        raise SystemExit(1)
    except OSError as error:
        print(f"Could not talk to the worker: {error}")
        raise SystemExit(1)
    finally:
        client_socket.close()


if __name__ == "__main__":
    main()
