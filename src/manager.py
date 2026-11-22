"""Connect to the worker and exchange a greeting."""

import socket


HOST = "127.0.0.1"
PORT = 5050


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
    print("KOS manager")
    client_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    client_socket.settimeout(5)
    try:
        client_socket.connect((HOST, PORT))
        print(f"Connected to {HOST}:{PORT}")
        client_socket.sendall("Hello Worker\n".encode("utf-8"))
        print("Sent: Hello Worker")
        reply = receive_message(client_socket)
        print(f"Received: {reply}")
    except KeyboardInterrupt:
        print("\nManager stopped.")
    except ConnectionRefusedError:
        print("Could not connect. Start the worker first in another terminal:")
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
