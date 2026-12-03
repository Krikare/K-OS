# KOS

KOS (Karthik Operating System) is a long-term project to build a distributed computing operating system.

The current prototype is a Python program. A Manager process stays running. Workers register, then send a short heartbeat every few seconds so the Manager can tell which computers have checked in recently. There is no task execution yet.

Python is the language for the first distributed computing engine. C and C++ stay in this folder for a future kernel and for low-level system work.

## Milestone 10

The Manager listens on `0.0.0.0:5050`. Each Worker connects, registers, and then keeps running. Every heartbeat is a new short TCP connection: one request, one reply, then the connection closes. There is no long-lived session.

```text
kos-worker                         kos-dev
Worker client                      Manager server
    |                                   |
    |  TCP connect :5050                |
    |---------------------------------->|  listening on 0.0.0.0:5050
    |  register                         |
    |---------------------------------->|  store node, last_seen, online
    |  register_ack accepted            |
    |<----------------------------------|
    |  close                            |
    |                                   |  health thread checks every 1s
    |  wait 5 seconds                   |
    |  TCP connect :5050                |
    |---------------------------------->|
    |  heartbeat (node id only)         |
    |---------------------------------->|  refresh last_seen
    |  heartbeat_ack accepted           |
    |<----------------------------------|
    |  close, then repeat               |
    |                                   |
    |  (no heartbeat for 15 seconds)    |
    |                                   |  mark that node offline
    |                                   |  keep the record
```

A heartbeat answers one question: has this node ID contacted the Manager recently? Online means the last accepted registration or heartbeat is less than 15 seconds old, measured with `time.monotonic()` on the Manager. It does not mean the CPU is idle, the disk is healthy, or the Worker can run a task.

Milestone 10 is implemented and checked by hand on `kos-dev` and `kos-worker`. Those checks covered normal heartbeats, offline detection, recovery with the same node ID, re-registration after a Manager restart, separate health tracking for two Workers, rejection of a duplicate registration while the node is online, and a clean shutdown that frees port 5050 so heartbeats continue after the Manager starts again. This change is not committed yet.

Milestone 9 was implemented, checked by hand on `kos-dev` and `kos-worker`, and committed.

## Completed work

1. A small C++ program that prints a status line and exits.
2. A resource monitor for CPU, memory, disk, and the operating system.
3. A persistent node ID for each machine, stored in `~/.kos/node_id`.
4. A TCP greeting between the Manager and a Worker.
5. One-shot registration of a Worker's node record.
6. A Manager that stays up, accepts many Workers, and keeps an in-memory registry.
7. Heartbeats, offline detection, and registration again after the Manager has lost the record or marked the node offline.

`kos-dev` and `kos-worker` are Ubuntu virtual machines. The Mac folder is shared into both at `/home/ubuntu/KOS`.

## Layout

- `src/main.py` prints three welcome lines.
- `src/manager.py` listens on port 5050, stores Workers, and runs the health check.
- `src/worker.py` registers, then sends heartbeats until Ctrl+C.
- `src/protocol.py` reads and writes one JSON object per line, and checks registrations and heartbeats.
- `src/node_info.py` reads the saved node ID and this computer's hostname, address, and CPU count.
- `src/resource_monitor.py` reads memory and the operating system. The registration report uses it to print RAM in GiB.
- `requirements.txt` lists extra Python libraries. It is empty because registration and heartbeats use the Python standard library. The resource monitor still needs `psutil`, which Ubuntu provides as `python3-psutil`. Install it on both virtual machines if it is missing: `sudo apt-get install python3-psutil`.
- `src/main.cpp` is the earlier C++ program.
- `CMakeLists.txt` tells CMake how to build that C++ program.
- `include/kos/` is reserved for later C++ headers.
- `tests/test_registration.py` checks message framing, registration, and the accept loop.
- `tests/test_heartbeat.py` checks heartbeats, offline detection, recovery, and shutdown.
- `docs/roadmap.md` says what is done and what is planned next.

## Worker lifecycle

The Worker has two stages.

Registration:

1. Read this computer's node record, including the ID saved in `~/.kos/node_id`.
2. Connect to the Manager and send `register`.
3. If the Manager accepts it, go on to heartbeats.
4. If the Manager is unreachable, or it says this node ID is already online, wait 5 seconds and try registration again.
5. If the data or the protocol version is rejected, print the reason and stop. Sending the same invalid message again would not help.

Heartbeats:

1. Wait 5 seconds.
2. Open a new connection and send `heartbeat` with the node ID only.
3. `accepted` means the Manager refreshed that node. Wait and send another heartbeat.
4. `unregistered` means the Manager has no record. Read the node record again and register.
5. A refused connection or a timeout stays in the heartbeat stage. The Worker waits 5 seconds and sends another heartbeat. A short network failure does not, by itself, mean the registration was forgotten.
6. A rejected heartbeat, or a reply that does not match this node ID, is printed and the Worker stops.

There is no goodbye message. The Manager decides a Worker is offline because the heartbeats stop.

Ctrl+C sets a stop flag and closes the socket the Worker is using, so the program can leave a blocked connection.

## Messages

Every message is one JSON object, then a newline, encoded as UTF-8. The protocol version is 1. A message larger than 64 KB is rejected.

Registration:

```json
{"type": "register", "protocol_version": 1, "node": {"node_id": "...", "hostname": "kos-worker"}}
```

The node object also includes IP address, CPU count, RAM in bytes, operating system, kernel release, and architecture.

Heartbeat:

```json
{"type": "heartbeat", "protocol_version": 1, "node_id": "..."}
```

The heartbeat does not include CPU, RAM, or a time chosen by the Worker. The Manager writes `last_seen` from its own monotonic clock when it accepts the message.

Replies:

- `register_ack` with status `accepted` stores the node and marks it online.
- `register_ack` with status `rejected` and code `already_online` means this node ID is already online. The stored record is not changed. The Worker tries again later.
- `register_ack` with status `rejected` and code `invalid` means the message itself is wrong. The Worker stops.
- `heartbeat_ack` with status `accepted` refreshes `last_seen` and marks the node online.
- `heartbeat_ack` with status `unregistered` means this ID is not in the registry. Nothing is created. The Worker registers.
- `heartbeat_ack` with status `rejected` means the heartbeat was not valid.

An accepted reply includes the same node ID the Worker sent. The Worker treats a different ID as a protocol error and stops.

## Registry and health

The registry is a dictionary in the Manager process. Each record keeps the machine facts from registration, plus:

- `last_seen`: the Manager's monotonic time of the last accepted registration or heartbeat.
- `status`: `online` or `offline`.

The health thread shares the Manager's stop flag. About once a second it takes the registry lock, reads the monotonic clock, and marks a node offline when `now - last_seen` is at least 15 seconds. It logs that change once. It does not log the same offline state on the next check, and it does not delete the record.

All inserts, heartbeat updates, offline changes, and snapshots take the same lock. The clock used for `last_seen` is read while that lock is held, and a heartbeat never moves `last_seen` backward. Sending and receiving stay outside the lock. A snapshot is a copy, so changing the copy does not change the live record.

These timings are named constants in `src/manager.py` and `src/worker.py`: heartbeat and retry are 5 seconds, the offline threshold is 15 seconds, and the health check period is 1 second.

## Duplicate registration and recovery

- A node ID the Manager has never seen is stored and marked online.
- The same ID, while online, is rejected. The first record, including `last_seen`, stays as it was.
- The same ID, after it is offline, is accepted again. The new message replaces the machine facts, sets `last_seen`, and marks the node online. That is how a Worker comes back. The node ID file is not rewritten.
- A heartbeat for a known ID refreshes `last_seen` and marks the node online, including when it had been offline.
- A heartbeat for an unknown ID does not create a record.

This check stops two normal registrations from overwriting each other. It is not authentication and it is not an exclusive session. Any program that presents the same UUID can refresh that record. The ID in `~/.kos/node_id` is a stable name for the machine, not a secret.

## Restart, threads, and shutdown

The registry is empty when the Manager process starts. After a restart, the next heartbeat gets `unregistered`, and the Worker registers again. Nothing is written to a database.

Each connection is handled on its own non-daemon thread. The accept loop drops threads that have already finished, so a Worker that heartbeats for a long time does not leave an endless list of finished threads behind.

Ctrl+C sets the stop flag, closes the listening socket, and shuts down sockets that are still in a request. Handler threads and the health thread are then joined. The registry lock is not held while sockets close or threads are joined. `SO_REUSEADDR` lets a new Manager bind to port 5050 after the old one has stopped.

## Run the welcome program

These commands run inside an Ubuntu virtual machine where `python3-psutil` is installed.

```bash
cd ~/KOS
python3 src/main.py
```

## Start the Manager

Run this on `kos-dev` and leave it running. Press Ctrl+C to stop it.

```bash
cd ~/KOS
python3 src/manager.py
```

## Start a Worker

On `kos-worker`, the default address is the Manager at `192.168.252.2` port `5050`:

```bash
cd ~/KOS
python3 src/worker.py
```

On the Manager's own machine:

```bash
python3 src/worker.py 127.0.0.1
```

The Worker does not listen on port 5050. Leave it running. It prints a line each time the Manager accepts a heartbeat. Stop it with Ctrl+C.

`192.168.252.2` exists only on the virtual network of this Mac. A computer on another network cannot use that address to reach the Manager.

## Tests

From the project directory, on a machine where `python3-psutil` is installed (`kos-dev` has it):

```bash
python3 -m compileall src tests
python3 -m unittest discover -s tests -v
```

These tests use localhost and a free port. Health checks use a stand-in clock, so the suite does not wait 15 seconds. They do not need a second virtual machine.

## Known limits

- The registry disappears when the Manager exits.
- Online only means a recent registration or heartbeat arrived.
- Heartbeats do not refresh CPU or RAM. Those values change only when a node registers again.
- There is no login, token, or check that the sender owns the node ID.
- The programs do not discover each other. The Worker is given the Manager's address.
- They are not set up to meet across the public internet.
- No tasks are accepted or run.
- Offline nodes stay in memory until the Manager exits.
- `psutil` is required for the node record. It is installed with `sudo apt-get install python3-psutil`, not from `requirements.txt`.

## Build the C++ program

The C++ files are unchanged. To build that earlier program inside Ubuntu:

```bash
cd ~/KOS
cmake -S . -B build
cmake --build build
./build/kos
```

The `build/` directory holds generated files and is not part of the source.
