"""Connect to the worker and exchange a greeting."""

import socket
import sys


DEFAULT_HOST = "192.168.252.3"
PORT = 5050


def worker_host_from_arguments():
    """Return the worker address. An extra argument selects a different worker."""
    if len(sys.argv) == 1:
        return DEFAULT_HOST
    if len(sys.argv) == 2:
        return sys.argv[1]
    print("Usage: python3 src/manager.py [worker-address]")
    raise SystemExit(1)


def receive_message(connection):
    """Read one line of text. A newline marks the end of the message."""
    chunks = []
    while True:
        chunk = connection.recv(1024)
        if not chunk:
            break
        chunks.append(chunk)
        if b"\n" in chunk:
            break

    received = b"".join(chunks)
    if b"\n" not in received:
        print("The connection closed before a complete message arrived.")
        raise SystemExit(1)

    line = received.split(b"\n", 1)[0]
    try:
        return line.decode("utf-8")
    except UnicodeDecodeError:
        print("The message was not valid UTF-8 text.")
        raise SystemExit(1)


def main():
    worker_host = worker_host_from_arguments()
    print("KOS manager")
    client_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    client_socket.settimeout(5)
    try:
        client_socket.connect((worker_host, PORT))
        print(f"Connected to {worker_host}:{PORT}")
        client_socket.sendall("Hello Worker\n".encode("utf-8"))
        print("Sent: Hello Worker")
        reply = receive_message(client_socket)
        print(f"Received: {reply}")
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
    except OSError as error:
        print(f"Could not talk to the worker: {error}")
        raise SystemExit(1)
    finally:
        client_socket.close()


if __name__ == "__main__":
    main()
