"""Connect to the Manager, register this computer, and exit."""

import socket
import sys

import psutil

from node_info import read_node_record
from protocol import (
    PROTOCOL_VERSION,
    MessageReader,
    ProtocolError,
    send_message,
)


DEFAULT_HOST = "192.168.252.2"
PORT = 5050
TIMEOUT_SECONDS = 5


def manager_host_from_arguments():
    """Return the Manager address. An extra argument selects a different Manager."""
    if len(sys.argv) == 1:
        return DEFAULT_HOST
    if len(sys.argv) == 2:
        return sys.argv[1]
    print("Usage: python3 src/worker.py [manager-address]")
    raise SystemExit(1)


def send_registration(connection, node):
    """Send this computer's record and print the Manager's reply."""
    print("[KOS Worker] Sending registration information...")
    send_message(
        connection,
        {
            "type": "register",
            "protocol_version": PROTOCOL_VERSION,
            "node": node,
        },
    )
    reader = MessageReader(connection)
    display_acknowledgement(reader.read_message(), node["node_id"])


def display_acknowledgement(acknowledgement, node_id):
    """Print whether the Manager stored this Worker."""
    if not isinstance(acknowledgement, dict) or acknowledgement.get("type") != "register_ack":
        print("[KOS Worker] The reply was not a registration acknowledgement.")
        raise SystemExit(1)

    status = acknowledgement.get("status")
    if status == "accepted":
        print("[KOS Worker] Registration accepted")
        print(f"[KOS Worker] Node ID: {acknowledgement.get('node_id', node_id)}")
        return
    if status == "rejected":
        print("[KOS Worker] Registration rejected")
        print(f"[KOS Worker] Reason: {acknowledgement.get('reason')}")
        print(f"[KOS Worker] Node ID: {node_id}")
        raise SystemExit(1)
    print(f"[KOS Worker] The Manager returned an unknown status: {status}")
    raise SystemExit(1)


def main():
    manager_host = manager_host_from_arguments()
    try:
        node = read_node_record()
    except (psutil.Error, OSError) as error:
        print(f"[KOS Worker] Could not read this computer's information: {error}")
        raise SystemExit(1)

    print(f"[KOS Worker] Connecting to Manager at {manager_host}:{PORT}")
    client_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    client_socket.settimeout(TIMEOUT_SECONDS)
    try:
        client_socket.connect((manager_host, PORT))
        send_registration(client_socket, node)
    except KeyboardInterrupt:
        print("\n[KOS Worker] Worker stopped.")
    except ConnectionRefusedError:
        print(f"[KOS Worker] Could not connect to {manager_host}:{PORT}.")
        print("[KOS Worker] Start the Manager first:")
        print("[KOS Worker] python3 src/manager.py")
        raise SystemExit(1)
    except TimeoutError:
        print("[KOS Worker] The Manager did not answer within 5 seconds.")
        raise SystemExit(1)
    except ProtocolError as error:
        print(f"[KOS Worker] Registration failed: {error}")
        raise SystemExit(1)
    except OSError as error:
        print(f"[KOS Worker] Could not talk to the Manager: {error}")
        raise SystemExit(1)
    finally:
        client_socket.close()
        print("[KOS Worker] Connection closed")


if __name__ == "__main__":
    main()
