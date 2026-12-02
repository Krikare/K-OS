"""Listen for Worker registrations and keep them in memory."""

import errno
import socket
import sys
import threading

from protocol import (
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


HOST = "0.0.0.0"
PORT = 5050
LISTEN_BACKLOG = 5
CLIENT_TIMEOUT_SECONDS = 5
# accept() in one thread is not interrupted by close() from another thread.
# A short timeout lets shutdown notice the stop flag.
LISTEN_TIMEOUT_SECONDS = 0.2

# Registered nodes stay here until this process exits. A closed connection
# does not mean the node was removed, and it does not mean the node is online.
node_registry = {}
registry_lock = threading.Lock()


def open_listening_socket(host, port):
    """Open the Manager's listening socket. SO_REUSEADDR lets a restart bind again."""
    server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server_socket.settimeout(LISTEN_TIMEOUT_SECONDS)
        server_socket.bind((host, port))
        server_socket.listen(LISTEN_BACKLOG)
    except OSError:
        server_socket.close()
        raise
    return server_socket


def snapshot_registry(registry, lock):
    """Copy the registry while holding the lock. Callers can read the copy freely."""
    with lock:
        return {node_id: dict(record) for node_id, record in registry.items()}


def register_connection(connection, client_address, registry, lock, client_timeout):
    """Register one Worker. A failure here does not stop the Manager."""
    client_host, client_port = client_address[:2]
    print(f"[KOS Manager] Connection received from {client_host}:{client_port}")
    try:
        connection.settimeout(client_timeout)
        reader = MessageReader(connection)
        message = reader.read_message()
        node = validate_registration(message)
        # Check and insert together. Network sends stay outside the lock.
        with lock:
            add_node(registry, node)
            registered_count = len(registry)
        send_message(connection, acceptance_message(node["node_id"]))
        print_registration_report(node, registered_count)
    except RegistrationRejected as error:
        send_rejection(connection, str(error))
    except ProtocolError as error:
        send_rejection(connection, str(error))
    except OSError as error:
        print(f"[KOS Manager] The client connection failed: {error}")
    except Exception as error:
        print(f"[KOS Manager] Could not finish this registration: {error}")
    finally:
        try:
            connection.close()
        except OSError:
            pass
        print("[KOS Manager] Client connection closed")


def serve(
    server_socket,
    registry,
    lock,
    threads,
    client_timeout=CLIENT_TIMEOUT_SECONDS,
    stop_event=None,
    on_handler_started=None,
):
    """Accept Workers until stop_event is set or the listening socket is closed."""
    print("[KOS Manager] Waiting for Worker connections...")
    while stop_event is None or not stop_event.is_set():
        try:
            connection, client_address = server_socket.accept()
        except TimeoutError:
            continue
        except OSError:
            break
        handler = threading.Thread(
            target=register_connection,
            args=(connection, client_address, registry, lock, client_timeout),
            name=f"registration-{client_address[0]}:{client_address[1]}",
        )
        threads.append(handler)
        handler.start()
        if on_handler_started is not None:
            on_handler_started(handler)


def send_rejection(connection, reason):
    """Tell the Worker the registration was refused, when the socket still works."""
    print("[KOS Manager] Registration rejected")
    print(f"[KOS Manager] Reason: {reason}")
    try:
        send_message(connection, rejection_message(reason))
    except (OSError, ProtocolError):
        print("[KOS Manager] The rejection could not be sent because the connection had closed.")


def print_registration_report(node, registered_count):
    """Print the stored registration. The count is a number, not an online status."""
    print("[KOS Manager] Registration accepted")
    print(f"[KOS Manager] Node ID: {node['node_id']}")
    print(f"[KOS Manager] Hostname: {node['hostname']}")
    print(f"[KOS Manager] IP address: {node['ip_address']}")
    print(f"[KOS Manager] CPU cores: {node['cpu_cores']}")
    print(f"[KOS Manager] RAM total: {format_gibibytes(node['ram_total_bytes'])}")
    print(f"[KOS Manager] RAM available: {format_gibibytes(node['ram_available_bytes'])}")
    print(f"[KOS Manager] Operating system: {node['os']}")
    print(f"[KOS Manager] OS release: {node['os_release']}")
    print(f"[KOS Manager] Architecture: {node['architecture']}")
    print(f"[KOS Manager] Total registered nodes: {registered_count}")


def main():
    if len(sys.argv) != 1:
        print("Usage: python3 src/manager.py")
        print("The Manager listens on 0.0.0.0:5050. Workers connect to it.")
        raise SystemExit(1)

    print("[KOS Manager] Starting Manager...")
    threads = []
    try:
        server_socket = open_listening_socket(HOST, PORT)
    except OSError as error:
        if error.errno == errno.EADDRINUSE:
            print(f"[KOS Manager] Port {PORT} is already in use.")
        else:
            print(f"[KOS Manager] Could not start the Manager: {error}")
        raise SystemExit(1)

    print(f"[KOS Manager] Listening on {HOST}:{PORT}")
    stop_event = threading.Event()
    try:
        serve(
            server_socket,
            node_registry,
            registry_lock,
            threads,
            stop_event=stop_event,
        )
    except KeyboardInterrupt:
        print("\n[KOS Manager] Stopping...")
    finally:
        stop_event.set()
        server_socket.close()
        for handler in threads:
            handler.join(timeout=CLIENT_TIMEOUT_SECONDS + 1)
        print("[KOS Manager] Manager stopped.")


if __name__ == "__main__":
    main()
