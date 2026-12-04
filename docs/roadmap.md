# KOS roadmap

KOS is a distributed computing platform. The current work is a Python Manager and Worker that run on Ubuntu virtual machines. A future kernel may still be written in C or C++. The C++ program in this folder only prints a status line.

## Done

1. A C++ program that starts, prints its status, and exits.
2. A Python resource monitor for CPU, memory, disk, and the operating system. It uses Ubuntu's `python3-psutil` package.
3. A persistent node ID, hostname, local address, CPU count, and memory reading for each machine. The ID is stored in `~/.kos/node_id`, outside the repository.
4. A TCP message between two programs on one machine, then between `kos-dev` and `kos-worker`.
5. Registration of a Worker's node record with versioned, newline-delimited JSON.
6. A Manager that stays running, accepts many Workers at once, and keeps those records in memory.
7. Milestone 10: worker heartbeats every 5 seconds, a Manager health check every second, and offline marking after 15 seconds of silence. An offline node can register again with the same ID. A Manager restart leaves an empty registry, and the Worker registers when it is told the ID is unknown. This was checked by hand on `kos-dev` and `kos-worker` and is committed.

8. Milestone 11: heartbeats may carry a CPU, RAM, and root-disk sample. The Manager stores the latest sample and a separate freshness time. A node can be online while that sample is missing or stale. This is implemented and has automated tests. It has not been checked by hand, and it is not committed yet.

## Next

Milestone 12 is Resource-Aware Worker Selection. It has not been started.

After that, the task path is still ahead: submit work to the Manager, send it to a selected Worker, return a result, and keep results across a Manager restart. Each of those needs its own design before code is written.

Later, and only after tasks work in the lab: authentication, finding Managers without a typed address, and a path between networks. Those stay out of scope until the task path exists.

## Not planned for the current engine

- A custom kernel.
- Docker, Kubernetes, or Redis.
- GPU monitoring.
- Internet-wide discovery.
