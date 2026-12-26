#!/usr/bin/env python3
"""satpi – log_setup

Shared logging setup for the satpi scripts.

Every script logs in the same format to stderr (captured by systemd's
journal) and, where wanted, to a log file — rotating or plain. The scripts
only differ in file name, size limits and level, so those are parameters.

Author: Andreas Horvath
Project: satpi
"""

from __future__ import annotations

import logging
import os
from contextlib import contextmanager
from logging.handlers import RotatingFileHandler
from typing import Iterator, Optional

LOG_FORMAT = "%(asctime)s [%(levelname)s] %(message)s"


def configure_logger(
    logger: logging.Logger,
    *,
    level: int = logging.INFO,
    log_file: Optional[str] = None,
    max_bytes: int = 0,
    backup_count: int = 0,
) -> None:
    """Reset *logger* to log to stderr and, if *log_file* is given, to that file.

    The file rotates once it exceeds *max_bytes* (keeping *backup_count* old
    files); with max_bytes=0 it is a plain, ever-growing file. The log
    file's directory is created if needed.
    """
    logger.setLevel(level)
    logger.handlers.clear()
    formatter = logging.Formatter(LOG_FORMAT)

    if log_file:
        log_dir = os.path.dirname(log_file)
        if log_dir:
            os.makedirs(log_dir, exist_ok=True)
        if max_bytes > 0:
            file_handler: logging.Handler = RotatingFileHandler(
                log_file, maxBytes=max_bytes, backupCount=backup_count
            )
        else:
            file_handler = logging.FileHandler(log_file)
        file_handler.setFormatter(formatter)
        logger.addHandler(file_handler)

    console_handler = logging.StreamHandler()
    console_handler.setFormatter(formatter)
    logger.addHandler(console_handler)


@contextmanager
def pass_log_file(logger: logging.Logger, pass_dir: str, filename: str) -> Iterator[str]:
    """Also log to <pass_dir>/<filename> for the duration of the with-block.

    Co-locates a script's log with the captured data, so each pass directory
    becomes self-contained forensics. Yields the log file's path.
    """
    log_path = os.path.join(pass_dir, filename)
    handler = logging.FileHandler(log_path)
    handler.setFormatter(logging.Formatter(LOG_FORMAT))
    logger.addHandler(handler)
    try:
        yield log_path
    finally:
        logger.removeHandler(handler)
        handler.close()
