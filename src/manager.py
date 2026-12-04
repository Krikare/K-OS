"""Listen for Worker registrations and heartbeats, and notice quiet Workers.

Each connection carries one request and one reply, then closes. A separate
health thread marks a Worker offline when its last accepted message is too old.
Online means the Manager heard from that node recently. It does not mean the
computer is healthy or ready for work.
"""

import errno
import socket
import sys
import threading
import time

from protocol import (
    CODE_INVALID,
    STATUS_ONLINE,
    MessageReader,
    ProtocolError,
    RegistrationRejected,
    acceptance_message,
    add_node,
    heartbeat_acceptance_message,
    heartbeat_rejection_message,
    heartbeat_unregistered_message,
    mark_offline_workers,
    note_heartbeat,
    rejection_message,
    resources_are_fresh,
    resources_from_heartbeat,
    send_message,
    validate_heartbeat,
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
# A Worker is offline when this much monotonic time has passed since the last
# accepted registration or heartbeat. The health thread looks about once a second.
OFFLINE_AFTER_SECONDS = 15
HEALTH_CHECK_INTERVAL_SECONDS = 1
# A stored sample is stale at this age even when heartbeats are still arriving.
RESOURCE_STALE_AFTER_SECONDS = 15
SHUTDOWN_JOIN_SECONDS = CLIENT_TIMEOUT_SECONDS + 1

# Registered nodes stay here until this process exits. Offline nodes stay too.
# A closed connection does not remove a node.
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


def copy_record(record):
    """Copy one registry record, including its nested resource sample."""
    copied = dict(record)
    resources = record.get("resources")
    if isinstance(resources, dict):
        copied["resources"] = dict(resources)
    return copied


def snapshot_registry(registry, lock):
    """Copy the registry while holding the lock. Callers can read the copy freely."""
    with lock:
        return {node_id: copy_record(record) for node_id, record in registry.items()}


def resource_stale_notices(registry, now, stale_after, already_logged):
    """Return hostnames whose sample just became stale.

    already_logged only stops the same notice from printing every second.
    Freshness itself comes from resources_are_fresh.
    """
    currently_stale = set()
    notices = []
    for node_id, record in registry.items():
        if record.get("status") != STATUS_ONLINE:
            continue
        if not isinstance(record.get("resources"), dict):
            continue
        if resources_are_fresh(record, now, stale_after):
            continue
        currently_stale.add(node_id)
        if node_id not in already_logged:
            notices.append((node_id, record.get("hostname", node_id)))
    already_logged.clear()
    already_logged.update(currently_stale)
    return notices


def scan_worker_health(registry, lock, clock, offline_after):
    """Mark stale Workers offline. The clock is read while the lock is held."""
    with lock:
        now = clock()
        return mark_offline_workers(registry, now, offline_after)


def health_monitor(
    registry,
    lock,
    stop_event,
    clock=None,
    offline_after=OFFLINE_AFTER_SECONDS,
    interval=HEALTH_CHECK_INTERVAL_SECONDS,
):
    """Check Worker freshness until stop_event is set.

    The check itself does not sleep. The wait can be interrupted immediately,
    which is what makes shutdown and tests able to stop this thread.
    """
    if clock is None:
        clock = time.monotonic
    logged_stale = set()
    print("[KOS Manager] Health monitoring started")
    print(f"[KOS Manager] Offline threshold: {offline_after:g} seconds")
    print(
        "[KOS Manager] Resource measurements stay fresh for "
        f"{RESOURCE_STALE_AFTER_SECONDS:g} seconds"
    )
    while not stop_event.is_set():
        if stop_event.wait(interval):
            break
        changed = scan_worker_health(registry, lock, clock, offline_after)
        for _node_id, hostname in changed:
            print(f"[KOS Manager] Worker status changed: {hostname} -> OFFLINE")
        with lock:
            notices = resource_stale_notices(
                registry,
                clock(),
                RESOURCE_STALE_AFTER_SECONDS,
                logged_stale,
            )
        for _node_id, hostname in notices:
            print(f"[KOS Manager] Resource measurements stale: {hostname}")


def prune_finished_handlers(threads, threads_lock):
    """Drop handler threads that have already finished."""
    with threads_lock:
        threads[:] = [handler for handler in threads if handler.is_alive()]


def close_active_connections(connections, connections_lock):
    """Unblock handlers by shutting down the sockets they are using."""
    with connections_lock:
        current = list(connections)
    for connection in current:
        try:
            connection.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        try:
            connection.close()
        except OSError:
            pass


def shutdown_manager(
    stop_event,
    server_socket,
    threads,
    threads_lock,
    connections,
    connections_lock,
    health_thread=None,
    serve_thread=None,
    join_timeout=SHUTDOWN_JOIN_SECONDS,
):
    """Stop accepting, unblock clients, and wait for Manager threads.

    When the accept loop runs on another thread, pass that thread. It is joined
    before the handler list is copied, so a connection accepted during shutdown
    is still tracked. The registry lock is not held here.
    """
    stop_event.set()
    try:
        server_socket.close()
    except OSError:
        pass
    if serve_thread is not None:
        serve_thread.join(timeout=join_timeout)
    close_active_connections(connections, connections_lock)
    with threads_lock:
        handlers = list(threads)
    for handler in handlers:
        # A thread that was stored but not started cannot be joined.
        if handler.ident is None and not handler.is_alive():
            continue
        handler.join(timeout=join_timeout)
        if handler.is_alive():
            print(f"[KOS Manager] A connection handler is still stopping: {handler.name}")
    if health_thread is not None:
        health_thread.join(timeout=join_timeout)
        if health_thread.is_alive():
            print("[KOS Manager] The health monitor is still stopping.")


def handle_connection(
    connection,
    client_address,
    registry,
    lock,
    client_timeout,
    clock,
    connections,
    connections_lock,
):
    """Handle one request. A failure here does not stop the Manager."""
    client_host, client_port = client_address[:2]
    try:
        connection.settimeout(client_timeout)
        reader = MessageReader(connection)
        try:
            message = reader.read_message()
        except ProtocolError as error:
            send_rejection(connection, str(error))
            return

        message_type = message.get("type")
        if message_type == "register":
            print(f"[KOS Manager] Connection received from {client_host}:{client_port}")
            handle_registration(connection, message, registry, lock, clock)
        elif message_type == "heartbeat":
            handle_heartbeat(connection, message, registry, lock, clock)
        else:
            print(f"[KOS Manager] Connection received from {client_host}:{client_port}")
            send_rejection(connection, "The message type is not supported.")
    except OSError as error:
        print(f"[KOS Manager] The client connection failed: {error}")
    except Exception as error:
        print(f"[KOS Manager] Could not finish this connection: {error}")
    finally:
        with connections_lock:
            connections.discard(connection)
        try:
            connection.close()
        except OSError:
            pass


def handle_registration(connection, message, registry, lock, clock):
    """Store a new Worker, or refresh one that has gone offline."""
    try:
        node = validate_registration(message)
    except ProtocolError as error:
        send_rejection(connection, str(error))
        return

    try:
        with lock:
            # Sample time inside the lock so an older update cannot land later.
            now = clock()
            outcome = add_node(registry, node, now)
            registered_count = len(registry)
            stored = copy_record(registry[node["node_id"]])
    except RegistrationRejected as error:
        send_rejection(connection, str(error), error.code)
        return

    try:
        send_message(connection, acceptance_message(node["node_id"]))
    except (OSError, ProtocolError) as error:
        print(f"[KOS Manager] The registration reply could not be sent: {error}")
        return
    print_registration_report(stored, registered_count, recovered=(outcome == "recovered"))


def handle_heartbeat(connection, message, registry, lock, clock):
    """Record a heartbeat. An unknown node ID does not create a record."""
    try:
        node_id = validate_heartbeat(message)
        resources = resources_from_heartbeat(message)
    except ProtocolError as error:
        send_heartbeat_rejection(connection, str(error))
        return

    with lock:
        now = clock()
        known = note_heartbeat(registry, node_id, now, resources)
        hostname = None
        logged_resources = None
        if known:
            hostname = registry[node_id]["hostname"]
            if resources is not None and registry[node_id].get("resources_seen") == now:
                logged_resources = dict(registry[node_id]["resources"])

    try:
        if known:
            send_message(connection, heartbeat_acceptance_message(node_id))
        else:
            send_message(connection, heartbeat_unregistered_message(node_id))
    except (OSError, ProtocolError) as error:
        print(f"[KOS Manager] The heartbeat reply could not be sent: {error}")
        return

    if known:
        print_heartbeat(hostname, logged_resources)
    else:
        print(f"[KOS Manager] Heartbeat from an unregistered node: {node_id}")


def print_heartbeat(hostname, resources):
    """Print one line for a heartbeat. Numbers appear only for a new sample."""
    if resources is None:
        print(
            f"[KOS Manager] Heartbeat received: {hostname} "
            "(no new resource measurements)"
        )
        return
    print(
        f"[KOS Manager] Heartbeat received: {hostname} "
        f"CPU {resources['cpu_percent']:.1f}% | "
        f"RAM available {format_gibibytes(resources['ram_available_bytes'])} | "
        f"RAM used {resources['ram_percent']:.1f}% | "
        f"Disk free {format_gibibytes(resources['disk_free_bytes'])} | "
        f"Disk used {resources['disk_percent']:.1f}%"
    )


def serve(
    server_socket,
    registry,
    lock,
    threads,
    client_timeout=CLIENT_TIMEOUT_SECONDS,
    stop_event=None,
    on_handler_started=None,
    clock=None,
    connections=None,
    connections_lock=None,
    threads_lock=None,
):
    """Accept Workers until stop_event is set or the listening socket is closed."""
    if clock is None:
        clock = time.monotonic
    if connections is None:
        connections = set()
    if connections_lock is None:
        connections_lock = threading.Lock()
    if threads_lock is None:
        threads_lock = threading.Lock()

    print("[KOS Manager] Waiting for Worker connections...")
    while stop_event is None or not stop_event.is_set():
        prune_finished_handlers(threads, threads_lock)
        try:
            connection, client_address = server_socket.accept()
        except TimeoutError:
            continue
        except OSError:
            break
        if stop_event is not None and stop_event.is_set():
            try:
                connection.close()
            except OSError:
                pass
            break

        handler = threading.Thread(
            target=handle_connection,
            args=(
                connection,
                client_address,
                registry,
                lock,
                client_timeout,
                clock,
                connections,
                connections_lock,
            ),
            name=f"client-{client_address[0]}:{client_address[1]}",
            daemon=False,
        )
        with connections_lock:
            connections.add(connection)
        with threads_lock:
            threads.append(handler)
        handler.start()
        if on_handler_started is not None:
            on_handler_started(handler)


def send_rejection(connection, reason, code=CODE_INVALID):
    """Tell the Worker the registration was refused, when the socket still works."""
    print("[KOS Manager] Registration rejected")
    print(f"[KOS Manager] Reason: {reason}")
    try:
        send_message(connection, rejection_message(reason, code))
    except (OSError, ProtocolError):
        print("[KOS Manager] The rejection could not be sent because the connection had closed.")


def send_heartbeat_rejection(connection, reason):
    """Tell the Worker the heartbeat was refused, when the socket still works."""
    print("[KOS Manager] Heartbeat rejected")
    print(f"[KOS Manager] Reason: {reason}")
    try:
        send_message(connection, heartbeat_rejection_message(reason))
    except (OSError, ProtocolError):
        print("[KOS Manager] The rejection could not be sent because the connection had closed.")


def print_registration_report(node, registered_count, recovered):
    """Print the stored registration and whether this Worker is now online."""
    hostname = node["hostname"]
    if recovered:
        print(f"[KOS Manager] Recovery registration accepted: {hostname}")
    else:
        print(f"[KOS Manager] Registration accepted: {hostname}")
    print(f"[KOS Manager] Node ID: {node['node_id']}")
    print(f"[KOS Manager] Hostname: {hostname}")
    print(f"[KOS Manager] IP address: {node['ip_address']}")
    print(f"[KOS Manager] CPU cores: {node['cpu_cores']}")
    print(f"[KOS Manager] RAM total: {format_gibibytes(node['ram_total_bytes'])}")
    print(f"[KOS Manager] RAM available: {format_gibibytes(node['ram_available_bytes'])}")
    print(f"[KOS Manager] Operating system: {node['os']}")
    print(f"[KOS Manager] OS release: {node['os_release']}")
    print(f"[KOS Manager] Architecture: {node['architecture']}")
    print(f"[KOS Manager] Total registered nodes: {registered_count}")
    if recovered:
        print(f"[KOS Manager] Worker status changed: {hostname} -> ONLINE")
    else:
        print("[KOS Manager] Worker status: ONLINE")


def main():
    if len(sys.argv) != 1:
        print("Usage: python3 src/manager.py")
        print("The Manager listens on 0.0.0.0:5050. Workers connect to it.")
        raise SystemExit(1)

    print("[KOS Manager] Starting Manager...")
    threads = []
    threads_lock = threading.Lock()
    connections = set()
    connections_lock = threading.Lock()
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
    health_thread = threading.Thread(
        target=health_monitor,
        args=(node_registry, registry_lock, stop_event),
        name="health-monitor",
        daemon=False,
    )
    health_thread.start()
    try:
        serve(
            server_socket,
            node_registry,
            registry_lock,
            threads,
            stop_event=stop_event,
            connections=connections,
            connections_lock=connections_lock,
            threads_lock=threads_lock,
        )
    except KeyboardInterrupt:
        print("\n[KOS Manager] Stopping...")
    finally:
        shutdown_manager(
            stop_event,
            server_socket,
            threads,
            threads_lock,
            connections,
            connections_lock,
            health_thread=health_thread,
        )
        print("[KOS Manager] Manager stopped.")


if __name__ == "__main__":
    main()
