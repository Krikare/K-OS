"""Register with the Manager, then keep sending heartbeats until stopped.

Each registration and each heartbeat opens its own short TCP connection.
A lost heartbeat connection does not mean the registration was forgotten.
The Worker registers again only when the Manager says the node is unregistered.
"""

import socket
import sys
import threading

import psutil

from node_info import read_node_record
from protocol import (
    CODE_ALREADY_ONLINE,
    MessageReader,
    ProtocolError,
    heartbeat_message,
    registration_message,
    send_message,
    validate_heartbeat_ack,
    validate_register_ack,
    validate_resources,
)
from resource_monitor import prime_cpu_usage_measurement, read_resource_sample


DEFAULT_HOST = "192.168.252.2"
PORT = 5050
TIMEOUT_SECONDS = 5
HEARTBEAT_INTERVAL_SECONDS = 5
RETRY_INTERVAL_SECONDS = 5


def manager_host_from_arguments():
    """Return the Manager address. An extra argument selects a different Manager."""
    if len(sys.argv) == 1:
        return DEFAULT_HOST
    if len(sys.argv) == 2:
        return sys.argv[1]
    print("Usage: python3 src/worker.py [manager-address]")
    raise SystemExit(1)


class LiveExchange:
    """Send one message on a new connection and return the Manager's reply."""

    def __init__(self, host, port, timeout, stop_event):
        self.host = host
        self.port = port
        self.timeout = timeout
        self.stop_event = stop_event
        self._lock = threading.Lock()
        self._socket = None

    def __call__(self, message):
        if self.stop_event.is_set():
            raise OSError("The Worker is stopping.")
        client = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        client.settimeout(self.timeout)
        with self._lock:
            if self.stop_event.is_set():
                client.close()
                raise OSError("The Worker is stopping.")
            self._socket = client
        try:
            client.connect((self.host, self.port))
            send_message(client, message)
            return MessageReader(client).read_message()
        finally:
            with self._lock:
                if self._socket is client:
                    self._socket = None
            try:
                client.close()
            except OSError:
                pass

    def close(self):
        """Unblock a connection that is waiting on the Manager."""
        with self._lock:
            client = self._socket
        if client is None:
            return
        try:
            client.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        try:
            client.close()
        except OSError:
            pass


def send_registration(connection, node):
    """Send one registration on an already open connection and read the reply."""
    print("[KOS Worker] Sending registration information...")
    send_message(connection, registration_message(node))
    acknowledgement = MessageReader(connection).read_message()
    status = validate_register_ack(acknowledgement, node["node_id"])
    if status != "accepted":
        print("[KOS Worker] Registration rejected")
        print(f"[KOS Worker] Reason: {acknowledgement.get('reason')}")
        raise ProtocolError(acknowledgement.get("reason") or "Registration was rejected.")
    print("[KOS Worker] Registration accepted")
    print(f"[KOS Worker] Node ID: {node['node_id']}")
    return acknowledgement


def establish_cpu_baseline(prime_cpu):
    """Prime the CPU counter. Return False when the baseline could not be set."""
    try:
        prime_cpu()
    except (psutil.Error, OSError) as error:
        print(f"[KOS Worker] Could not start CPU measurement: {error}")
        print("[KOS Worker] A heartbeat will be sent without resource measurements.")
        return False
    return True


def sample_for_heartbeat(cpu_ready, prime_cpu, read_sample):
    """Return a valid sample and whether the CPU baseline is ready.

    When the baseline is missing, this call establishes it and returns no
    sample. That discarded reading is not utilization, even if it is 0%.
    A reading failure clears the baseline so the next cycle primes again.
    """
    if not cpu_ready:
        return None, establish_cpu_baseline(prime_cpu)
    try:
        sample = read_sample()
    except (psutil.Error, OSError) as error:
        print(f"[KOS Worker] Could not read resource measurements: {error}")
        print("[KOS Worker] Sending a heartbeat without resource measurements.")
        return None, False
    try:
        return validate_resources(sample), True
    except ProtocolError as error:
        print(f"[KOS Worker] Resource measurements were not sent: {error}")
        return None, True


def run_worker(
    manager_host,
    port,
    stop_event,
    read_record,
    exchange,
    wait=None,
    heartbeat_interval=HEARTBEAT_INTERVAL_SECONDS,
    retry_interval=RETRY_INTERVAL_SECONDS,
    prime_cpu=None,
    read_sample=None,
):
    """Register, then heartbeat, until stop_event is set or a message is invalid.

    Return 0 on a clean stop and 1 when the Worker must give up.
    """
    if wait is None:
        wait = stop_event.wait

    while not stop_event.is_set():
        try:
            node = read_record()
        except (psutil.Error, OSError) as error:
            print(f"[KOS Worker] Could not read this computer's information: {error}")
            return 1

        node_id = node["node_id"]
        print(f"[KOS Worker] Connecting to Manager at {manager_host}:{port}")
        try:
            reply = exchange(registration_message(node))
        except ProtocolError as error:
            print(f"[KOS Worker] Registration failed: {error}")
            return 1
        except OSError:
            if stop_event.is_set():
                break
            print("[KOS Worker] Manager unavailable")
            print(f"[KOS Worker] Retrying registration in {retry_interval:g} seconds")
            if wait(retry_interval):
                break
            continue

        try:
            status = validate_register_ack(reply, node_id)
        except ProtocolError as error:
            print(f"[KOS Worker] Registration failed: {error}")
            return 1

        if status == "rejected":
            reason = reply.get("reason")
            print("[KOS Worker] Registration rejected")
            print(f"[KOS Worker] Reason: {reason}")
            if reply.get("code") == CODE_ALREADY_ONLINE:
                print(f"[KOS Worker] Retrying registration in {retry_interval:g} seconds")
                if wait(retry_interval):
                    break
                continue
            print("[KOS Worker] This problem will not be fixed by trying again.")
            return 1

        print("[KOS Worker] Registration accepted")
        print(f"[KOS Worker] Node ID: {node_id}")
        print(f"[KOS Worker] Heartbeat interval: {heartbeat_interval:g} seconds")
        outcome = heartbeat_until_stopped(
            node_id,
            stop_event,
            exchange,
            wait,
            heartbeat_interval,
            retry_interval,
            prime_cpu=prime_cpu,
            read_sample=read_sample,
        )
        if outcome == "unregistered":
            continue
        if outcome == "failed":
            return 1
        break

    print("[KOS Worker] Worker stopped.")
    return 0


def heartbeat_until_stopped(
    node_id,
    stop_event,
    exchange,
    wait,
    heartbeat_interval,
    retry_interval,
    prime_cpu=None,
    read_sample=None,
):
    """Send heartbeats until stopped, unregistered, or the message is invalid.

    The first heartbeat waits one interval so registration and the heartbeat
    are not sent in the same instant. CPU is primed before that wait, and the
    reading after the wait is the first real measurement. A network failure
    stays in this stage and waits the retry interval. Only an unregistered
    reply goes back to registration.
    """
    if prime_cpu is None:
        prime_cpu = prime_cpu_usage_measurement
    if read_sample is None:
        read_sample = read_resource_sample
    cpu_ready = establish_cpu_baseline(prime_cpu)
    pause = heartbeat_interval
    while not stop_event.is_set():
        if wait(pause):
            return "stopped"
        if stop_event.is_set():
            return "stopped"
        resources, cpu_ready = sample_for_heartbeat(cpu_ready, prime_cpu, read_sample)
        try:
            reply = exchange(heartbeat_message(node_id, resources))
        except ProtocolError as error:
            print(f"[KOS Worker] Heartbeat failed: {error}")
            return "failed"
        except OSError:
            if stop_event.is_set():
                return "stopped"
            print("[KOS Worker] Manager unavailable")
            print(f"[KOS Worker] Retrying heartbeat in {retry_interval:g} seconds")
            pause = retry_interval
            continue

        try:
            status = validate_heartbeat_ack(reply, node_id)
        except ProtocolError as error:
            print(f"[KOS Worker] Heartbeat failed: {error}")
            return "failed"

        if status == "accepted":
            print("[KOS Worker] Heartbeat acknowledged")
            pause = heartbeat_interval
            continue
        if status == "unregistered":
            print("[KOS Worker] Node is unregistered")
            print("[KOS Worker] Registering again")
            return "unregistered"
        print("[KOS Worker] Heartbeat rejected")
        print(f"[KOS Worker] Reason: {reply.get('reason')}")
        print("[KOS Worker] This problem will not be fixed by trying again.")
        return "failed"

    return "stopped"


def main():
    manager_host = manager_host_from_arguments()
    stop_event = threading.Event()
    exchange = LiveExchange(manager_host, PORT, TIMEOUT_SECONDS, stop_event)
    try:
        exit_code = run_worker(
            manager_host,
            PORT,
            stop_event,
            read_node_record,
            exchange,
        )
    except KeyboardInterrupt:
        stop_event.set()
        exchange.close()
        print("\n[KOS Worker] Worker stopped.")
        raise SystemExit(0)
    raise SystemExit(exit_code)


if __name__ == "__main__":
    main()
