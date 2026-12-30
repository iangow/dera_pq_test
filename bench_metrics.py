"""CPU and host diagnostics for one benchmark run, outside its wall timer."""

import os
import resource
import subprocess
import sys
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from time import thread_time

_PAGE_COUNTERS = {
    "swap_in_pages": ("Swapins", "pswpin"),
    "swap_out_pages": ("Swapouts", "pswpout"),
    "compressed_pages": ("Compressions", None),
    "decompressed_pages": ("Decompressions", None),
}


def _pages():
    """Read cumulative page counts. Leave unavailable counters missing."""
    try:
        if sys.platform == "darwin":
            text = subprocess.check_output(
                ["/usr/bin/vm_stat"], text=True, timeout=5
            )
            fields = dict(
                line.rstrip(".").split(": ", 1)
                for line in text.splitlines()
                if ": " in line
            )
            index = 0
        elif sys.platform.startswith("linux"):
            fields = dict(
                line.split()
                for line in Path("/proc/vmstat").read_text().splitlines()
            )
            index = 1
        else:
            return {}
    except (OSError, subprocess.SubprocessError, ValueError):
        return {}
    return {
        name: int(fields[key])
        for name, keys in _PAGE_COUNTERS.items()
        if (key := keys[index]) and fields.get(key, "").strip().isdigit()
    }


def _load():
    try:
        return tuple(round(x, 3) for x in os.getloadavg())
    except OSError:
        return (None, None, None)


@contextmanager
def diagnostics(*, include_thread=False):
    """Collect deltas for waited children and optionally the HTTP client.

    The loopback server runs in separate threads. Count the calling thread
    only when it performs client work. Keep vm_stat outside the CPU window
    because its own subprocess also contributes to RUSAGE_CHILDREN.
    """
    start_pages = _pages()
    start_load = _load()
    row = {
        "started_utc": datetime.now(UTC).isoformat(timespec="milliseconds"),
        "logical_cpus": os.cpu_count(),
    }
    before = resource.getrusage(resource.RUSAGE_CHILDREN)
    thread_start = thread_time() if include_thread else 0
    yield row
    client = thread_time() - thread_start if include_thread else 0
    after = resource.getrusage(resource.RUSAGE_CHILDREN)
    end_load = _load()
    end_pages = _pages()

    user = after.ru_utime - before.ru_utime
    system = after.ru_stime - before.ru_stime
    row.update(
        cpu_seconds=round(user + system + client, 6),
        child_user_seconds=round(user, 6),
        child_system_seconds=round(system, 6),
        client_thread_seconds=round(client, 6),
    )
    for minutes, start, end in zip(
        (1, 5, 15), start_load, end_load, strict=True
    ):
        row[f"load{minutes}_start"] = start
        row[f"load{minutes}_end"] = end
    row["page_bytes"] = resource.getpagesize()
    for key in _PAGE_COUNTERS:
        a = start_pages.get(key)
        b = end_pages.get(key)
        row[key] = (
            b - a if a is not None and b is not None and b >= a else None
        )
