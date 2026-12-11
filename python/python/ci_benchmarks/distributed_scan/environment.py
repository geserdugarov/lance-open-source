# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The Lance Authors

"""Build identity and hardware description recorded with every result file."""

from __future__ import annotations

import hashlib
import os
import platform
import subprocess
import sys
from pathlib import Path
from typing import Any, Dict, Optional

import lance
import numpy as np
import pyarrow as pa

from ci_benchmarks.distributed_scan.planning import DEFAULT_ADAPTER


def _git(directory: Path, *args: str) -> Optional[str]:
    try:
        completed = subprocess.run(
            ["git", "-C", str(directory), *args],
            capture_output=True,
            text=True,
            timeout=30,
            check=True,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    return completed.stdout.strip()


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as artifact:
        for chunk in iter(lambda: artifact.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _source_identity(directory: Path) -> Dict[str, Any]:
    # A wheel inside a checkout's .venv belongs to the installed distribution.
    # Only a tracked package file ties its executable source to that checkout.
    if (
        _git(directory, "ls-files", "--error-unmatch", "--", "__init__.py")
        == "__init__.py"
    ):
        revision = _git(directory, "rev-parse", "HEAD")
        status = _git(directory, "status", "--porcelain")
    else:
        revision = status = None
    return {
        "source_revision": revision,
        "source_dirty": None if status is None else bool(status),
    }


def import_paths() -> Dict[str, str]:
    """Resolve the actual packages and extension loaded by a local process."""
    return {
        "harness": str(Path(__file__).resolve().parent),
        "lance_package": str(Path(lance.__file__).resolve().parent),
        "native_extension": str(Path(lance.lance.__file__).resolve()),
    }


def build_identity(hash_artifacts: bool = True) -> Dict[str, Any]:
    """Versions, native artifact and source revision of the Lance under test.

    Hashing the native extension identifies the exact binary even when the
    version string is shared by several local builds.
    """
    paths = import_paths()
    native = Path(paths["native_extension"])
    return {
        **_source_identity(Path(paths["lance_package"])),
        "harness": {
            "path": paths["harness"],
            **_source_identity(Path(paths["harness"])),
        },
        "lance_version": lance.__version__,
        "lance_package": paths["lance_package"],
        "planning_adapter": os.environ.get("DSCAN_PLANNING_ADAPTER", DEFAULT_ADAPTER),
        "native_artifacts": [
            {
                "path": str(native),
                "size_bytes": native.stat().st_size,
                "sha256": _sha256(native) if hash_artifacts else None,
            }
        ],
        "pyarrow_version": pa.__version__,
        "numpy_version": np.__version__,
        "python_version": sys.version,
        "python_implementation": platform.python_implementation(),
    }


def _cpu_model() -> Optional[str]:
    try:
        with open("/proc/cpuinfo") as cpuinfo:
            for line in cpuinfo:
                if line.startswith("model name"):
                    return line.split(":", 1)[1].strip()
    except OSError:
        pass
    return platform.processor() or None


def hardware() -> Dict[str, Any]:
    try:
        memory = os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES")
    except (ValueError, OSError, AttributeError):
        memory = None
    usable = len(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else None
    return {
        "platform": platform.platform(),
        "machine": platform.machine(),
        "cpu_model": _cpu_model(),
        "logical_cpus": os.cpu_count(),
        "usable_cpus": usable,
        "memory_bytes": memory,
    }


# Environment variables that change how Lance reads: thread pools, the I/O
# scheduler and the scan defaults that the workers leave unset. Only these are
# recorded, so that other variables, such as credentials, never reach results
# that are meant to be published.
RECORDED_LANCE_SETTINGS = (
    "LANCE_CPU_THREADS",
    "LANCE_DEFAULT_FRAGMENT_READAHEAD",
    "LANCE_DEFAULT_IO_BUFFER_SIZE",
    "LANCE_FILE_SINGLE_GET_RANGE",
    "LANCE_IO_THREADS",
    "LANCE_IO_CORE_RESERVATION",
    "LANCE_MAX_IOP_SIZE",
    "LANCE_PARALLEL_TAIL_READ",
    "LANCE_USE_LITE_SCHEDULER",
    "LANCE_BYPASS_INDIRECT_IO_BACKPRESSURE",
    "LANCE_URING_BLOCK_SIZE",
    "LANCE_URING_CURRENT_THREAD",
    "LANCE_URING_IO_PARALLELISM",
    "LANCE_URING_POLL_TIMEOUT_MS",
    "LANCE_URING_QUEUE_DEPTH",
    "LANCE_URING_SUBMIT_BATCH_SIZE",
    "LANCE_URING_THREAD_COUNT",
)


def lance_settings() -> Dict[str, str]:
    """The recorded Lance read settings that are set in this process."""
    return {
        name: os.environ[name] for name in RECORDED_LANCE_SETTINGS if name in os.environ
    }
