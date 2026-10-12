"""Cross-source OS lock and cooperative process-tree/disk resource checks."""
import gc
import logging
import os
import shutil
import tempfile
from pathlib import Path

logger = logging.getLogger('crawler.resources')


class ResourceLimitError(RuntimeError):
    pass


class HostLock:
    """One crawler per host/user; OS releases the lock when a process dies."""
    def __init__(self, path=None):
        self.path = Path(path or Path(tempfile.gettempdir()) / 'lakehouse-crawler.lock')
        self.handle = None

    def __enter__(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.handle = self.path.open('a+b')
        if self.path.stat().st_size == 0:
            self.handle.write(b'0')
            self.handle.flush()
        self.handle.seek(0)
        try:
            if os.name == 'nt':
                import msvcrt
                msvcrt.locking(self.handle.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(self.handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as error:
            self.handle.close()
            self.handle = None
            raise ResourceLimitError('Another crawler is running; wait until it finishes') from error
        return self

    def __exit__(self, *exc):
        if self.handle is not None:
            if os.name == 'nt':
                import msvcrt
                self.handle.seek(0)
                msvcrt.locking(self.handle.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                import fcntl
                fcntl.flock(self.handle, fcntl.LOCK_UN)
            self.handle.close()


def free_disk_gb(path):
    existing = Path(path).resolve()
    while not existing.exists():
        if existing.parent == existing:
            raise ResourceLimitError(f'Output/raw drive is unavailable: {path}')
        existing = existing.parent
    return shutil.disk_usage(existing).free / 1024 ** 3


class MemoryGuard:
    def __init__(self, max_memory_mb=1500, *, process=None):
        import psutil
        self.psutil = psutil
        self.process = process or psutil.Process()
        self.limit = max_memory_mb
        self.peak_rss_mb = 0.0
        self.checks = 0

    def rss_mb(self):
        try:
            processes = [self.process, *self.process.children(recursive=True)]
            total = 0
            for process in processes:
                try:
                    total += process.memory_info().rss
                except self.psutil.NoSuchProcess:
                    continue
        except self.psutil.AccessDenied as error:
            raise ResourceLimitError('Cannot measure complete process-tree RSS') from error
        rss = total / 1024 ** 2
        self.peak_rss_mb = max(self.peak_rss_mb, rss)
        return rss

    def check(self, *, flush=None, recycle=None):
        rss = self.rss_mb()
        self.checks += 1
        if self.checks == 1 or self.checks % 10 == 0:
            logger.info('Process-tree RSS %.1f MB; peak %.1f MB; limit %s MB', rss, self.peak_rss_mb, self.limit)
        if rss <= self.limit:
            return rss
        if flush:
            flush()
        if recycle:
            recycle()
        gc.collect()
        rss = self.rss_mb()
        if rss > self.limit:
            raise ResourceLimitError(f'Process-tree RSS {rss:.1f} MB exceeds {self.limit} MB; output checkpointed')
        return rss
