"""Wait for one manager and register this computer."""

import errno
import socket

import psutil

from node_info import read_node_record
from protocol import (
    PROTOCOL_VERSION,
    MessageReader,
    ProtocolError,
    acceptance_message,
    rejection_message,
    send_message,
    validate_register_request,
)


HOST = "0.0.0.0"
PORT = 5050


def register_with_manager(connection):
    """Complete one registration conversation on an open connection."""
    reader = MessageReader(connection)
    try:
        request = reader.read_message()
        validate_register_request(request)
    except ProtocolError as error:
        try:
            send_message(connection, rejection_message(str(error)))
        except (OSError, ProtocolError):
            print("The rejection could not be sent because the connection had closed.")
        print("Registration rejected")
        print(f"Reason: {error}")
        raise SystemExit(1)

    try:
        node = read_node_record()
    except (psutil.Error, OSError) as error:
        send_message(connection, rejection_message(str(error)))
        print("Registration rejected")
        print(f"Reason: {error}")
        raise SystemExit(1)

    send_message(
        connection,
        {
            "type": "register",
            "protocol_version": PROTOCOL_VERSION,
            "node": node,
        },
    )
    print(f"Sent registration for node {node['node_id']}")
    display_acknowledgement(reader.read_message())


def display_acknowledgement(acknowledgement):
    """Print the Manager's final reply."""
    if not isinstance(acknowledgement, dict) or acknowledgement.get("type") != "register_ack":
        print("The manager's reply was not a registration acknowledgement.")
        raise SystemExit(1)

    status = acknowledgement.get("status")
    if status == "accepted":
        print("Registration accepted")
        print(f"Node ID: {acknowledgement.get('node_id')}")
        return
    if status == "rejected":
        print("Registration rejected")
        print(f"Reason: {acknowledgement.get('reason')}")
        raise SystemExit(1)
    print(f"The manager returned an unknown registration status: {status}")
    raise SystemExit(1)


def main():
    print("KOS worker")
    server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    connection = None
    try:
        server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server_socket.bind((HOST, PORT))
        server_socket.listen(1)
        print(f"Listening on {HOST}:{PORT}")
        connection, client_address = server_socket.accept()
        connection.settimeout(5)
        client_host, client_port = client_address
        print(f"Manager connected from {client_host}:{client_port}")
        register_with_manager(connection)
    except KeyboardInterrupt:
        print("\nWorker stopped.")
    except ProtocolError as error:
        print(f"Registration failed: {error}")
        raise SystemExit(1)
    except OSError as error:
        if error.errno == errno.EADDRINUSE:
            print(f"Port {PORT} is already in use.")
            print("Close the other program using that port, then start the worker again.")
        else:
            print(f"Could not run the worker: {error}")
        raise SystemExit(1)
    finally:
        if connection is not None:
            connection.close()
        server_socket.close()


if __name__ == "__main__":
    main()
