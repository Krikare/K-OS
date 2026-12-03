# KOS roadmap

KOS is a distributed computing platform. The current work is a Python Manager and Worker that run on Ubuntu virtual machines. A future kernel may still be written in C or C++. The C++ program in this folder only prints a status line.

## Done

1. A C++ program that starts, prints its status, and exits.
2. A Python resource monitor for CPU, memory, disk, and the operating system. It uses Ubuntu's `python3-psutil` package.
3. A persistent node ID, hostname, local address, CPU count, and memory reading for each machine. The ID is stored in `~/.kos/node_id`, outside the repository.
4. A TCP message between two programs on one machine, then between `kos-dev` and `kos-worker`.
5. Registration of a Worker's node record with versioned, newline-delimited JSON.
6. A Manager that stays running, accepts many Workers at once, and keeps those records in memory.
7. Worker heartbeats every 5 seconds, a Manager health check every second, and offline marking after 15 seconds of silence. An offline node can register again. A Manager restart leaves an empty registry, and the Worker registers when it is told the ID is unknown.

Milestone 10, the heartbeat work, is in the working tree. It has automated tests. It has not yet been checked by hand on the two virtual machines, and it is not committed.

## Next

These are not started. Each one needs its own design before code is written.

1. Let a user submit a piece of work to the Manager.
2. Let the Manager choose an online Worker and send that work.
3. Let the Worker run it and return a result.
4. Keep results somewhere that survives a Manager restart.

Later, and only after tasks work in the lab: authentication, finding Managers without a typed address, and a path between networks. Those are out of scope until the task path exists.

## Not planned for the current engine

- A custom kernel.
- Docker, Kubernetes, or Redis.
- GPU monitoring.
- Internet-wide discovery.
