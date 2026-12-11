# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The Lance Authors

"""CPU time and peak resident memory of the current process.

CPU time covers every thread of the process, including Lance's native thread
pools. On Linux the peak RSS high-water mark can be reset, so a measured phase
reports its own peak (``peak_rss_scope == "phase"``). Elsewhere only the peak
since process start is available (``"process_lifetime"``). The POSIX
``resource`` module is required; it does not exist on Windows.
"""

from __future__ import annotations

import os
import sys
from typing import Any, Dict, Optional

try:
    import resource
except ImportError:
    resource = None

# Whether this platform can measure the harness's processes.
AVAILABLE = resource is not None

_PROC_STATUS = "/proc/self/status"
_CLEAR_REFS = "/proc/self/clear_refs"


def cpu_seconds() -> Dict[str, float]:
    usage = resource.getrusage(resource.RUSAGE_SELF)
    return {"user": usage.ru_utime, "system": usage.ru_stime}


def _status_kib(field: str) -> Optional[int]:
    try:
        with open(_PROC_STATUS) as status:
            for line in status:
                if line.startswith(field + ":"):
                    return int(line.split()[1])
    except OSError:
        return None
    return None


def reset_peak_rss() -> bool:
    """Reset the peak RSS high-water mark; False where unsupported."""
    try:
        with open(_CLEAR_REFS, "w") as clear_refs:
            # "5" resets VmHWM to the current RSS (Linux >= 4.0).
            clear_refs.write("5")
        return True
    except OSError:
        return False


def snapshot(peak_reset: bool) -> Dict[str, Any]:
    """CPU seconds and memory of this process.

    ``peak_reset`` states whether :func:`reset_peak_rss` succeeded at the start
    of the phase, which decides the scope of ``peak_rss_bytes``.
    """
    hwm_kib = _status_kib("VmHWM")
    rss_kib = _status_kib("VmRSS")
    if hwm_kib is not None:
        peak = hwm_kib * 1024
        scope = "phase" if peak_reset else "process_lifetime"
    else:
        max_rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        # ru_maxrss is in bytes on macOS and KiB elsewhere.
        peak = max_rss if sys.platform == "darwin" else max_rss * 1024
        scope = "process_lifetime"
    return {
        "pid": os.getpid(),
        "cpu_s": cpu_seconds(),
        "rss_bytes": None if rss_kib is None else rss_kib * 1024,
        "peak_rss_bytes": peak,
        "peak_rss_scope": scope,
    }


def phase_delta(start: Dict[str, Any], end: Dict[str, Any]) -> Dict[str, Any]:
    """Resources one process used between two snapshots."""
    return {
        "pid": end["pid"],
        "cpu_user_s": end["cpu_s"]["user"] - start["cpu_s"]["user"],
        "cpu_system_s": end["cpu_s"]["system"] - start["cpu_s"]["system"],
        "peak_rss_bytes": end["peak_rss_bytes"],
        "peak_rss_scope": end["peak_rss_scope"],
        "rss_bytes_start": start["rss_bytes"],
        "rss_bytes_end": end["rss_bytes"],
    }


def io_record(stats) -> Dict[str, int]:
    """Object-store read operations and bytes."""
    return {"read_iops": stats.read_iops, "read_bytes": stats.read_bytes}
