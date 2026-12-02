# KOS

KOS (Karthik Operating System) is a long-term project to build a distributed computing operating system.

The current prototype is a Python program. A Manager can register one Worker over TCP. There is no task execution yet.

Python is the language for the first distributed computing engine. C and C++ stay in this folder for a future kernel and for low-level system work.

## Layout

- `src/main.py` prints three welcome lines.
- `src/manager.py` asks a Worker to register.
- `src/worker.py` listens on port 5050 and answers with this computer's information.
- `src/protocol.py` reads and writes one JSON object per line.
- `requirements.txt` lists extra Python libraries. It is empty because registration uses the Python standard library. The resource monitor still needs `psutil`, which Ubuntu provides as `python3-psutil`.
- `src/main.cpp` is the earlier C++ program.
- `CMakeLists.txt` tells CMake how to build that C++ program.
- `include/kos/` is reserved for later C++ headers.
- `tests/test_registration.py` checks message framing and registration rules.
- `docs/roadmap.md` describes the milestones.

## Run the Python program

These commands run inside the Ubuntu virtual machine. The source files stay in the KOS directory on the Mac, which is mounted at `/home/ubuntu/KOS`.

```bash
cd ~/KOS
python3 src/main.py
```

## Register a Worker

Start the Worker on `kos-worker`, then start the Manager on `kos-dev`. The Manager connects to `192.168.252.3` port `5050`.

```bash
python3 src/worker.py
```

```bash
python3 src/manager.py
```

On one machine, `python3 src/manager.py 127.0.0.1` talks to a Worker on that same machine. The registration is stored in memory only until the Manager exits. It does not prove the Worker's identity.

## Build the C++ program

The C++ files are unchanged. To build that earlier program inside Ubuntu:

```bash
cd ~/KOS
cmake -S . -B build
cmake --build build
./build/kos
```

The `build/` directory holds generated files and is not part of the source.
