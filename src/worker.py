"""Wait for one manager and answer its greeting."""

import errno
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
        message = receive_message(connection)
        print(f"Received: {message}")
        connection.sendall("Hello Manager\n".encode("utf-8"))
        print("Sent: Hello Manager")
    except KeyboardInterrupt:
        print("\nWorker stopped.")
    except TimeoutError:
        print("The manager did not send a message within 5 seconds.")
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
