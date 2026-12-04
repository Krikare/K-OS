"""Report CPU, memory, disk, and operating system details for this computer."""

try:
    import psutil
except ImportError:
    print("psutil is not installed.")
    print("Inside Ubuntu, run: sudo apt-get install python3-psutil")
    raise SystemExit(1)

import platform


def format_gibibytes(size_in_bytes):
    """Turn a byte count into a short gibibyte string, such as 1.91 GiB."""
    gibibytes = size_in_bytes / (1024 ** 3)
    return f"{gibibytes:.2f} GiB"


def read_cpu_usage_percent():
    """Measure CPU use over one second. A zero-length sample often reads 0.0."""
    return psutil.cpu_percent(interval=1)


def prime_cpu_usage_measurement():
    """Start a non-blocking CPU baseline and discard that first reading.

    The value returned by this call is not a measurement. The next
    non-blocking read is the first real percentage.
    """
    psutil.cpu_percent(interval=None)


def read_resource_sample():
    """Read the guest's CPU, RAM, and root disk as one sample.

    The CPU figure is the change since the previous non-blocking read.
    Call prime_cpu_usage_measurement first and discard that result.
    A later call is a real measurement, including a genuine 0%.
    """
    memory = read_memory()
    disk = read_disk()
    cpu_percent = psutil.cpu_percent(interval=None)
    return {
        "cpu_percent": cpu_percent,
        "ram_total_bytes": memory.total,
        "ram_available_bytes": memory.available,
        "ram_percent": memory.percent,
        "disk_total_bytes": disk.total,
        "disk_free_bytes": disk.free,
        "disk_percent": disk.percent,
    }


def read_memory():
    """Return the operating system's memory figures."""
    return psutil.virtual_memory()


def read_disk():
    """Return disk figures for the Ubuntu system disk."""
    return psutil.disk_usage("/")


def read_operating_system():
    """Return the name, release, and processor type of this operating system."""
    return {
        "system": platform.system(),
        "release": platform.release(),
        "architecture": platform.machine(),
    }


def show_cpu():
    usage_percent = read_cpu_usage_percent()
    print(f"CPU usage: {usage_percent:.1f}%")


def show_memory():
    memory = read_memory()
    print(f"RAM total: {format_gibibytes(memory.total)}")
    print(f"RAM available: {format_gibibytes(memory.available)}")
    print(f"RAM usage: {memory.percent:.1f}%")


def show_disk():
    disk = read_disk()
    print(f"Disk total: {format_gibibytes(disk.total)}")
    print(f"Disk available: {format_gibibytes(disk.free)}")


def show_operating_system():
    operating_system = read_operating_system()
    print(f"Operating system: {operating_system['system']}")
    print(f"OS release: {operating_system['release']}")
    print(f"Architecture: {operating_system['architecture']}")


def show_safely(section_name, show_function):
    """Print one section. If that reading fails, report it and continue."""
    try:
        show_function()
    except (psutil.Error, OSError) as error:
        print(f"Could not read {section_name}: {error}")


def main():
    print("KOS resource monitor")
    show_safely("CPU", show_cpu)
    show_safely("memory", show_memory)
    show_safely("disk", show_disk)
    show_safely("operating system", show_operating_system)


if __name__ == "__main__":
    main()
