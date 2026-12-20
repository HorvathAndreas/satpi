#!/usr/bin/env python3
"""satpi – sdr_lock

Advisory, system-wide lock for exclusive RTL-SDR access.

Every satpi process that opens the dongle (SatDump via receive_pass.py,
rtl_power/rtl_test via measure_noise_floor.py) takes this lock first, so two
jobs starting in the same second can no longer race for the USB device.

The lock is a flock(2) on LOCK_PATH. The kernel releases it automatically
when the holding process exits (also on crash/SIGKILL), so there are no
stale locks to clean up.

Author: Andreas Horvath
Project: satpi
"""

from __future__ import annotations

import fcntl
import os
import time
from contextlib import contextmanager
from typing import Iterator, Optional

LOCK_PATH = "/run/lock/satpi-sdr.lock"


def _open_lock_file(path: str) -> int:
    """Open (and create if needed) the lock file. Falls back to read-only,
    which is sufficient for flock(), if the file belongs to another user."""
    try:
        fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o666)
        try:
            os.fchmod(fd, 0o666)  # let other users (root vs. andreas) open it too
        except OSError:
            pass
        return fd
    except PermissionError:
        return os.open(path, os.O_RDONLY)


def acquire_sdr_lock(
    timeout: float = 0.0,
    poll_interval: float = 0.5,
    path: str = LOCK_PATH,
) -> Optional[int]:
    """Try to take the SDR lock.

    timeout <= 0 means a single non-blocking attempt. Returns the open file
    descriptor (pass it to release_sdr_lock) or None if the lock is held by
    someone else for longer than *timeout* seconds.
    """
    fd = _open_lock_file(path)
    deadline = time.monotonic() + max(timeout, 0.0)
    while True:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return fd
        except BlockingIOError:
            if time.monotonic() >= deadline:
                os.close(fd)
                return None
            time.sleep(poll_interval)


def release_sdr_lock(fd: Optional[int]) -> None:
    """Release a lock obtained from acquire_sdr_lock (None is a no-op)."""
    if fd is None:
        return
    try:
        fcntl.flock(fd, fcntl.LOCK_UN)
    finally:
        os.close(fd)


@contextmanager
def sdr_lock(timeout: float = 0.0, path: str = LOCK_PATH) -> Iterator[bool]:
    """Context manager variant. Yields True if the lock was acquired."""
    fd = acquire_sdr_lock(timeout=timeout, path=path)
    try:
        yield fd is not None
    finally:
        release_sdr_lock(fd)
