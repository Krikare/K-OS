# KOS

KOS (Karthik Operating System) is a long-term project to build a distributed computing operating system.

The current prototype is a Python program. It prints three welcome lines and exits. There is no networking yet.

Python is the language for the first distributed computing engine. C and C++ stay in this folder for a future kernel and for low-level system work.

## Layout

- `src/main.py` is the Python program.
- `requirements.txt` lists extra Python libraries. It is empty for now.
- `src/main.cpp` is the earlier C++ program.
- `CMakeLists.txt` tells CMake how to build that C++ program.
- `include/kos/` is reserved for later C++ headers.
- `tests/` is reserved for later tests.
- `docs/roadmap.md` describes the milestones.

## Run the Python program

These commands run inside the Ubuntu virtual machine. The source files stay in the KOS directory on the Mac, which is mounted at `/home/ubuntu/KOS`.

```bash
cd ~/KOS
python3 src/main.py
```

## Build the C++ program

The C++ files are unchanged. To build that earlier program inside Ubuntu:

```bash
cd ~/KOS
cmake -S . -B build
cmake --build build
./build/kos
```

The `build/` directory holds generated files and is not part of the source.
