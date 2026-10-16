"""One locked category job, page checkpoints and bounded shared output."""
import importlib
import json
import logging
import time
import random
from pathlib import Path
from uuid import uuid4

from .queue import DiskQueue
from .resources import HostLock, MemoryGuard, ResourceLimitError, free_disk_gb
from .writer import StreamingWriter
from .paths import source_paths


class RunContext:
    def __init__(self, source, args, root, writer, queue, guard):
        self.source, self.args, self.root = source, args, root
        self.writer, self.queue, self.guard = writer, queue, guard
        self.raw_dir = source_paths(source, args, root)['raw'] / f'batch_date={args.batch_date}' / f'run_id={args.run_id}'
        self.pages = 0
        self.items_seen = 0
        self.catalog_end = None

    def mark_catalog_end(self, reason):
        self.catalog_end = reason

    def check(self, recycle=None):
        self.guard.check(flush=self.writer.flush, recycle=recycle)
        for path in ((self.raw_dir, self.writer.root) if self.args.min_free_disk_gb else ()):
            if free_disk_gb(path) < self.args.min_free_disk_gb:
                self.writer.flush()
                raise ResourceLimitError(f'Free disk below {self.args.min_free_disk_gb} GB: {path}')

    def finish_page(self, page, recycle=None):
        self.writer.flush()
        self.queue.checkpoint('progress', {'last_page_done': page, 'records_emitted': self.writer.count})
        self.pages += 1
        self.check(recycle)

    def emit(self, record):
        self.writer.append(record)

    def before_request(self):
        delay = getattr(self.args, 'delay_ms', 1000) / 1000
        if delay:
            time.sleep(random.uniform(0.8, 1.2) * delay)
        self.check()

    def save_raw(self, path, content):
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        # Retried attempts use the saved response; raw is never overwritten.
        if not path.exists():
            with path.open('x', encoding='utf-8', newline='') as handle:
                handle.write(content)
        return path


def execute(source, args, root):
    root = Path(root)
    paths = source_paths(source, args, root)
    output_base = args.output_root or paths['processed']
    output_dir = output_base / f'ingest_date={args.batch_date}' / f'batch={args.batch_id}'
    raw_dir = paths['raw'] / f'batch_date={args.batch_date}' / f'run_id={args.batch_id}'
    started = time.monotonic()
    guard = ctx = None
    run_handlers = []
    status = 'failed'
    try:
        with HostLock():
            for path in (raw_dir, output_dir):
                if free_disk_gb(path) < args.min_free_disk_gb:
                    raise ResourceLimitError(f'Insufficient free disk before crawl: {path}')
            guard = MemoryGuard(args.max_memory_mb)
            guard.check()
            # Runtime imports happen only after host lock and startup checks.
            pipeline = importlib.import_module('src.pipeline').run
            log_dir = paths['logs']
            log_dir.mkdir(parents=True, exist_ok=True)
            run_handlers = [logging.FileHandler(log_dir / f'crawler_{args.batch_id}.log', encoding='utf-8'),
                            logging.StreamHandler()]
            logging.basicConfig(level=getattr(logging, args.log_level),
                                format='%(asctime)s %(levelname)s %(message)s',
                                handlers=run_handlers, force=True)
            with StreamingWriter(output_dir, args.category) as writer:
                with DiskQueue(output_dir / f'_work_{args.category}_{uuid4().hex}.sqlite3') as queue:
                    ctx = RunContext(source, args, root, writer, queue, guard)
                    ctx.check()
                    pipeline(ctx)
                    ctx.check()
                    if getattr(args, 'until_end', False):
                        if not ctx.catalog_end:
                            raise ValueError('No catalog terminal evidence; refusing completion marker')
                        expected = getattr(ctx, 'expected_catalog_count', None)
                        if expected is not None and writer.count != expected:
                            raise ValueError('Unique output count differs from declared catalog total')
                        coverage = dict(coverage_complete=True, termination=ctx.catalog_end,
                                        source=source, category=args.category, batch_id=args.batch_id,
                                        pages=ctx.pages, records=writer.count, delisting_enabled=False)
                        (output_dir / f'_CATALOG_{args.category}.json').write_text(
                            json.dumps(coverage, sort_keys=True), encoding='utf-8')
                    writer.finalize()
            status = 'success'
    except Exception as error:
        logging.getLogger('crawler').error('%s: %s', source, error, exc_info=args.log_level == 'DEBUG')
    finally:
        for handler in run_handlers:
            logging.getLogger().removeHandler(handler)
            handler.close()
    print(json.dumps({'source': source, 'category': args.category, 'mode': args.mode,
                      'records_emitted': ctx.writer.count if ctx else 0,
                      'items_seen': ctx.items_seen if ctx else 0, 'pages': ctx.pages if ctx else 0,
                      'coverage_complete': bool(status == 'success' and ctx and ctx.catalog_end and getattr(args, 'until_end', False)),
                      'peak_rss_mb': round(guard.peak_rss_mb, 2) if guard else None,
                      'duration_s': round(time.monotonic() - started, 2), 'status': status}, ensure_ascii=True))
    return 0 if status == 'success' else 1
