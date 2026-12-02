# KOS

KOS (Karthik Operating System) is a long-term project to build a distributed computing operating system.

The current prototype is a Python program. A Manager process stays running and remembers Workers that register. There is no task execution yet, and a registered Worker is not marked online.

Python is the language for the first distributed computing engine. C and C++ stay in this folder for a future kernel and for low-level system work.

## Milestone 9

The Manager is the TCP server. Workers are TCP clients. The Manager keeps listening after each registration. Each Worker sends one registration, reads the reply, and exits.

```text
kos-worker                         kos-dev
Worker client                      Manager server
    |                                   |
    |  TCP connect 192.168.252.2:5050   |
    |---------------------------------->|  listening on 0.0.0.0:5050
    |  register                         |
    |---------------------------------->|  validate, lock, store
    |  register_ack                     |
    |<----------------------------------|
    |  close and exit                   |
    X                                   |  keep listening
```

The registration connection is temporary. Closing it does not delete the node. The registry lives only in the Manager process. Heartbeats, which would tell the Manager whether a stored node is still reachable, are planned for Milestone 10.

Milestone 9 is implemented. Manual checks on the two virtual machines are still to be done, and this change is not committed yet.

## Completed work

- `kos-dev` and `kos-worker` are Ubuntu virtual machines. The Mac folder is shared into both at `/home/ubuntu/KOS`.
- The resource monitor reports CPU, memory, disk, and the operating system.
- Each machine keeps its own node ID in `~/.kos/node_id`.
- A greeting, then a one-shot registration, proved the two machines can exchange TCP messages.
- Milestone 8, which is committed, registered one Worker and then stopped both programs. The Manager placed that call.
- Milestone 9 reverses that call. Workers connect to the Manager, and the Manager stays up.

## Layout

- `src/main.py` prints three welcome lines.
- `src/manager.py` listens on port 5050 and stores registrations in memory.
- `src/worker.py` connects to the Manager, sends this computer's record, and exits.
- `src/protocol.py` reads and writes one JSON object per line, and checks a registration.
- `src/node_info.py` reads the saved node ID and this computer's hostname, address, and CPU count.
- `src/resource_monitor.py` reads memory and the operating system. The registration report uses it to print RAM in GiB.
- `requirements.txt` lists extra Python libraries. It is empty because registration uses the Python standard library. The resource monitor still needs `psutil`, which Ubuntu provides as `python3-psutil`.
- `src/main.cpp` is the earlier C++ program.
- `CMakeLists.txt` tells CMake how to build that C++ program.
- `include/kos/` is reserved for later C++ headers.
- `tests/test_registration.py` checks message framing, validation, and the Manager's accept loop.
- `docs/roadmap.md` is an early sketch. The behavior described in this README is the current one.

## Registration protocol

Both messages are one JSON object followed by a newline, encoded as UTF-8. The protocol version is 1. A message larger than 64 KB is rejected.

1. The Worker connects.
2. The Worker sends `register` with its node record. The record includes the node ID, hostname, IP address, CPU count, RAM in bytes, operating system, kernel release, and architecture.
3. The Manager checks the shape of that data. This is not authentication.
4. The Manager stores a new node ID and replies with `register_ack` and status `accepted`.
5. A duplicate node ID, or data that fails the check, gets `register_ack` with status `rejected` and a reason. The original record is left unchanged.
6. The Worker closes. The Manager keeps listening.

The Manager gives each connection its own thread. The thread checks the node ID and inserts the record while holding one lock, so two Workers with the same ID cannot both be stored. Sending and receiving happen outside that lock. A bad message, a timeout, or a client that disconnects ends that thread only.

## Run the welcome program

These commands run inside an Ubuntu virtual machine.

```bash
cd ~/KOS
python3 src/main.py
```

## Start the Manager

Run this on `kos-dev` and leave it running. It listens on `0.0.0.0:5050`, so a Worker on another machine can connect. Press Ctrl+C to stop it. That sets a stop flag, the accept loop notices within a fraction of a second, active registrations are allowed to finish, and the listening socket is closed so a new Manager can use port 5050.

```bash
cd ~/KOS
python3 src/manager.py
```

## Register a Worker

On `kos-worker`, the default address is the Manager at `192.168.252.2` port `5050`:

```bash
cd ~/KOS
python3 src/worker.py
```

On the Manager's own machine:

```bash
python3 src/worker.py 127.0.0.1
```

A different Manager address uses the same form:

```bash
python3 src/worker.py 192.168.252.2
```

The Worker does not listen on port 5050. Running it again with the same node ID is rejected, and the first record stays. Two processes on one virtual machine share one node ID because the ID file is `~/.kos/node_id` for that machine.

## Tests

From the project directory, on a machine where `python3-psutil` is installed:

```bash
python3 -m unittest tests/test_registration.py -v
python3 -m unittest discover -s tests -v
python3 -m compileall src tests
```

These tests use localhost and a free port. They do not need the Multipass virtual machines.

## Registry limits

The registry is a dictionary inside the Manager process. It is empty again when the Manager exits. Nothing is written to a database. A stored node is a node that registered successfully. It is not a claim that the Worker is still connected or available.

## Build the C++ program

The C++ files are unchanged. To build that earlier program inside Ubuntu:

```bash
cd ~/KOS
cmake -S . -B build
cmake --build build
./build/kos
```

The `build/` directory holds generated files and is not part of the source.
