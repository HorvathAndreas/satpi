#!/usr/bin/env python3
"""satpi – iq_tee

Record the raw IQ stream of a pass while SatDump demodulates it live.

SatDump's "live" mode cannot write the baseband it is demodulating, and the
dongle can only be opened by one process. IqTee therefore owns the dongle
through rtl_sdr, writes every byte it delivers to a file, and at the same
time serves the stream on a local TCP port speaking just enough of the
rtl_tcp protocol for SatDump's "rtltcp" source to consume it.

Tuning (frequency, sample rate, gain) is done by rtl_sdr; the control
commands SatDump sends over the socket are read and discarded, so SatDump
cannot retune the dongle behind the recording's back.

The reader loop does nothing but drain rtl_sdr's pipe: file and socket are
each fed through their own queue and thread. A stalled disk (page-cache
writeback on the SD card can block write() for most of a second) or a slow
SatDump therefore never backs up into rtl_sdr, which would silently drop
samples. The file queue may buffer up to FILE_QUEUE_MAX_CHUNKS in RAM.

Output format: interleaved unsigned 8-bit I/Q ("cu8"), exactly as delivered
by the RTL2832 — 2 bytes per sample.

Author: Andreas Horvath
Project: satpi
"""

from __future__ import annotations

import fcntl
import logging
import os
import queue
import socket
import struct
import subprocess
import threading
import time
from datetime import datetime, timezone
from typing import Any, Dict, Optional

logger = logging.getLogger("satpi.iq_tee")

RTL_SDR_BLOCK_BYTES = 16 * 16384      # rtl_sdr default output block
READ_CHUNK_BYTES = 1 << 18
PIPE_BUFFER_BYTES = 1 << 20
QUEUE_MAX_CHUNKS = 256                # ~14 s of 2.4 MS/s before SatDump loses data
FILE_QUEUE_MAX_CHUNKS = 2048          # up to ~512 MB RAM (~110 s) while the disk stalls
BYTES_PER_SAMPLE = 2
F_SETPIPE_SZ = getattr(fcntl, "F_SETPIPE_SZ", 1031)


class IqTee:
    """rtl_sdr → (IQ file, rtl_tcp-compatible local socket)."""

    def __init__(
        self,
        iq_path: Optional[str],
        frequency_hz: int,
        sample_rate: int,
        gain: float,
        device: str = "0",
        rtl_sdr_log: Optional[str] = None,
        satpireceive_bin: Optional[str] = None,
        bias_t: bool = False,
        serve_rtl_tcp: bool = True,
    ) -> None:
        # iq_path None: only forward the stream, do not record it.
        # satpireceive_bin None: read the dongle with rtl_sdr.
        # serve_rtl_tcp True: SatDump connects to a local socket (self.port).
        # serve_rtl_tcp False: the stream goes to a pipe, see attach_pipe().
        self.iq_path = iq_path
        self.satpireceive_bin = satpireceive_bin
        self.bias_t = bias_t
        self.serve_rtl_tcp = serve_rtl_tcp
        self.receiver_version: Optional[str] = None
        self.frequency_hz = int(frequency_hz)
        self.sample_rate = int(sample_rate)
        self.gain = float(gain)
        self.device = str(device)
        self.rtl_sdr_log = rtl_sdr_log

        self.port: Optional[int] = None
        self.first_chunk_utc: Optional[datetime] = None
        self.last_chunk_utc: Optional[datetime] = None
        self.bytes_written = 0
        self.bytes_read = 0
        self.bytes_dropped_for_client = 0
        self.bytes_dropped_for_file = 0
        self.max_file_queue_chunks = 0
        self.write_error: Optional[str] = None

        self._proc: Optional[subprocess.Popen] = None
        self._log_fh = None
        self._server: Optional[socket.socket] = None
        self._client: Optional[socket.socket] = None
        self._client_ready = threading.Event()
        self._stop = threading.Event()
        self._queue: "queue.Queue[Optional[bytes]]" = queue.Queue(maxsize=QUEUE_MAX_CHUNKS)
        self._file_queue: "queue.Queue[Optional[bytes]]" = queue.Queue(maxsize=FILE_QUEUE_MAX_CHUNKS)
        self._threads: list[threading.Thread] = []

    # -- lifecycle -----------------------------------------------------------

    def start(self, startup_wait: float = 3.0) -> bool:
        """Start rtl_sdr and the local server. Returns False if no samples
        arrive within *startup_wait* seconds (dongle busy, rtl_sdr missing…);
        in that case everything is torn down again."""
        if self.iq_path is not None:
            os.makedirs(os.path.dirname(self.iq_path), exist_ok=True)

        if self.serve_rtl_tcp:
            self._server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            self._server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            self._server.bind(("127.0.0.1", 0))
            self._server.listen(1)
            self.port = self._server.getsockname()[1]

        if self.satpireceive_bin is not None:
            self.receiver_version = self._query_version(self.satpireceive_bin)
            cmd = [
                self.satpireceive_bin,
                "--device", self.device,
                "--frequency", str(self.frequency_hz),
                "--sample-rate", str(self.sample_rate),
                "--gain", str(self.gain),
                "--stdout",
            ]
            if self.bias_t:
                cmd.append("--bias-t")
        else:
            cmd = [
                "rtl_sdr",
                "-d", self.device,
                "-f", str(self.frequency_hz),
                "-s", str(self.sample_rate),
                "-g", str(self.gain),
                "-",
            ]
        logger.info("IQ tee command: %s", " ".join(cmd))
        try:
            self._log_fh = open(self.rtl_sdr_log, "ab") if self.rtl_sdr_log else None
            self._proc = subprocess.Popen(
                cmd,
                stdout=subprocess.PIPE,
                stderr=self._log_fh if self._log_fh else subprocess.DEVNULL,
                bufsize=0,
            )
        except OSError as e:
            logger.error("Could not start %s: %s", cmd[0], e)
            self.stop()
            return False

        try:
            fcntl.fcntl(self._proc.stdout.fileno(), F_SETPIPE_SZ, PIPE_BUFFER_BYTES)
        except OSError:
            pass

        targets = [self._read_loop, self._write_loop]
        if self.serve_rtl_tcp:
            targets.append(self._serve_loop)
        for target in targets:
            t = threading.Thread(target=target, daemon=True)
            t.start()
            self._threads.append(t)

        deadline = time.monotonic() + startup_wait
        while time.monotonic() < deadline:
            if self.bytes_read > 0:
                return True
            if self._proc.poll() is not None:
                break
            time.sleep(0.05)
        if self.bytes_read > 0:
            return True
        logger.error(
            "%s delivered no samples within %.0fs (rc=%s)",
            os.path.basename(cmd[0]), startup_wait, self._proc.poll(),
        )
        self.stop()
        return False

    @staticmethod
    def _query_version(binary: str) -> Optional[str]:
        """Version number from '<binary> --version' ("satpireceive 1.2.0")."""
        try:
            out = subprocess.run([binary, "--version"], capture_output=True,
                                 text=True, timeout=5).stdout.split()
        except (OSError, subprocess.TimeoutExpired):
            return None
        return out[-1] if out else None

    def attach_pipe(self, pipe) -> None:
        """Feed the stream to *pipe* (stdin of the decoder) until the receiver
        ends, then close it so that the decoder sees the end of the data."""
        try:
            fcntl.fcntl(pipe.fileno(), F_SETPIPE_SZ, PIPE_BUFFER_BYTES)
        except OSError:
            pass
        t = threading.Thread(target=self._pipe_loop, args=(pipe,), daemon=True)
        t.start()
        self._threads.append(t)

    def is_alive(self) -> bool:
        return self._proc is not None and self._proc.poll() is None

    def stop(self) -> None:
        """Stop rtl_sdr and close file and sockets. Safe to call twice."""
        self._stop.set()
        if self._proc is not None and self._proc.poll() is None:
            self._proc.terminate()
            try:
                self._proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self._proc.kill()
                self._proc.wait()
        try:
            self._queue.put_nowait(None)
        except queue.Full:
            pass
        for s in (self._client, self._server):
            if s is not None:
                try:
                    # Wakes a thread that is still waiting in accept().
                    s.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
                try:
                    s.close()
                except OSError:
                    pass
        for t in self._threads:
            t.join(timeout=30)
        self._threads = []
        if self._log_fh is not None:
            self._log_fh.close()
            self._log_fh = None

    def metadata(self) -> Dict[str, Any]:
        """Describe the recording (for the JSON sidecar / reception.json)."""
        def iso(dt: Optional[datetime]) -> Optional[str]:
            return dt.isoformat().replace("+00:00", "Z") if dt else None

        return {
            "iq_file": self.iq_path,
            "format": "cu8",
            "bytes_per_sample": BYTES_PER_SAMPLE,
            "sample_rate": self.sample_rate,
            "frequency_hz": self.frequency_hz,
            "gain": self.gain,
            "device": self.device,
            "bias_t": self.bias_t,
            "receiver": "satpireceive" if self.satpireceive_bin is not None else "rtl_sdr",
            "receiver_version": self.receiver_version,
            "size_bytes": self.bytes_written,
            "samples": self.bytes_written // BYTES_PER_SAMPLE,
            # Wall-clock arrival of the first/last block in this process. The
            # first sample was taken up to one block earlier than
            # first_chunk_utc; align two stations by cross-correlation.
            "first_chunk_utc": iso(self.first_chunk_utc),
            "last_chunk_utc": iso(self.last_chunk_utc),
            "block_bytes": RTL_SDR_BLOCK_BYTES,
            "bytes_not_forwarded_to_satdump": self.bytes_dropped_for_client,
            "bytes_not_written_to_file": self.bytes_dropped_for_file,
            "max_file_queue_mb": round(self.max_file_queue_chunks * READ_CHUNK_BYTES / 1e6, 1),
            # Samples that never left the dongle/USB stack: compare what
            # arrived with what the wall clock says should have arrived.
            "samples_missing_estimate": self._missing_estimate(),
            "write_error": self.write_error,
        }

    def _missing_estimate(self) -> Optional[int]:
        if self.first_chunk_utc is None or self.last_chunk_utc is None:
            return None
        elapsed = (self.last_chunk_utc - self.first_chunk_utc).total_seconds()
        expected = elapsed * self.sample_rate + RTL_SDR_BLOCK_BYTES // BYTES_PER_SAMPLE
        return int(round(expected - self.bytes_read / BYTES_PER_SAMPLE))

    # -- threads -------------------------------------------------------------

    def _read_loop(self) -> None:
        assert self._proc is not None and self._proc.stdout is not None
        fd = self._proc.stdout.fileno()
        try:
            while True:
                chunk = os.read(fd, READ_CHUNK_BYTES)
                if not chunk:
                    break
                now = datetime.now(timezone.utc)
                if self.first_chunk_utc is None:
                    self.first_chunk_utc = now
                self.last_chunk_utc = now
                self.bytes_read += len(chunk)

                if self.iq_path is not None:
                    try:
                        self._file_queue.put_nowait(chunk)
                    except queue.Full:
                        self.bytes_dropped_for_file += len(chunk)

                if self._client_ready.is_set():
                    try:
                        self._queue.put_nowait(chunk)
                    except queue.Full:
                        self.bytes_dropped_for_client += len(chunk)
        except OSError as e:
            logger.error("IQ tee reader failed: %s", e)
        finally:
            self._file_queue.put(None)     # writer drains everything first
            try:
                self._queue.put_nowait(None)
            except queue.Full:
                pass

    def _write_loop(self) -> None:
        if self.iq_path is None:
            return
        try:
            with open(self.iq_path, "wb", buffering=0) as out:
                while True:
                    self.max_file_queue_chunks = max(
                        self.max_file_queue_chunks, self._file_queue.qsize()
                    )
                    chunk = self._file_queue.get()
                    if chunk is None:
                        break
                    if self.write_error is not None:
                        continue           # keep draining so the reader never blocks
                    try:
                        out.write(chunk)
                        self.bytes_written += len(chunk)
                    except OSError as e:
                        # Disk full etc.: SatDump keeps being fed regardless.
                        self.write_error = str(e)
                        logger.error("IQ file write failed, recording stops: %s", e)
        except OSError as e:
            self.write_error = self.write_error or str(e)
            logger.error("IQ tee writer failed: %s", e)
            while self._file_queue.get() is not None:
                pass

    def _serve_loop(self) -> None:
        assert self._server is not None
        try:
            client, _ = self._server.accept()
        except OSError:
            return
        self._client = client
        try:
            client.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            # rtl_tcp greeting: magic, tuner type (5 = R820T), gain count.
            client.sendall(b"RTL0" + struct.pack(">II", 5, 29))
            threading.Thread(target=self._drain_commands, args=(client,), daemon=True).start()
            self._client_ready.set()
            while True:
                chunk = self._queue.get()
                if chunk is None:
                    break
                client.sendall(chunk)
        except OSError as e:
            if not self._stop.is_set():
                logger.warning("SatDump disconnected from IQ tee: %s", e)
        finally:
            self._client_ready.clear()
            try:
                client.close()
            except OSError:
                pass

    def _pipe_loop(self, pipe) -> None:
        fd = pipe.fileno()
        self._client_ready.set()
        try:
            while True:
                chunk = self._queue.get()
                if chunk is None:
                    break
                view = memoryview(chunk)
                while view:
                    view = view[os.write(fd, view):]
        except OSError as e:
            if not self._stop.is_set():
                logger.warning("Decoder stopped reading from IQ tee: %s", e)
        finally:
            self._client_ready.clear()
            try:
                pipe.close()
            except OSError:
                pass

    @staticmethod
    def _drain_commands(client: socket.socket) -> None:
        """Read and discard rtl_tcp control commands sent by SatDump."""
        try:
            while client.recv(4096):
                pass
        except OSError:
            pass


def prune_old_recordings(iq_dir: str, keep_days: float) -> int:
    """Delete IQ recordings (and their sidecars) older than *keep_days*.

    Returns the number of bytes freed. keep_days <= 0 disables pruning.
    """
    if keep_days <= 0 or not os.path.isdir(iq_dir):
        return 0
    cutoff = time.time() - keep_days * 86400
    freed = 0
    for name in os.listdir(iq_dir):
        if not name.endswith((".cu8", ".cu8.json")):
            continue
        path = os.path.join(iq_dir, name)
        try:
            st = os.stat(path)
            if st.st_mtime < cutoff:
                os.remove(path)
                freed += st.st_size
                logger.info("Pruned old IQ recording: %s", name)
        except OSError as e:
            logger.warning("Could not prune %s: %s", path, e)
    return freed
