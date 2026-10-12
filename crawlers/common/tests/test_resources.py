import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from common.resources import HostLock, MemoryGuard, ResourceLimitError


class ResourceTests(unittest.TestCase):
    def test_lock_rejects_second_process_and_releases(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'host.lock'
            code = 'from common.resources import HostLock; import sys; lock=HostLock(sys.argv[1]); lock.__enter__()'
            env = dict(__import__('os').environ, PYTHONPATH=str(Path(__file__).resolve().parents[2]))
            with HostLock(path):
                result = subprocess.run([sys.executable, '-c', code, str(path)], env=env, capture_output=True)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(b'Another crawler', result.stderr)
            with HostLock(path):
                pass

    def test_guard_counts_children_and_flushes_before_recycle(self):
        child = Mock()
        child.memory_info.return_value.rss = 80 * 1024 ** 2
        process = Mock()
        process.children.return_value = [child]
        process.memory_info.return_value.rss = 30 * 1024 ** 2
        guard = MemoryGuard(100, process=process)
        order = []
        with self.assertRaises(ResourceLimitError):
            guard.check(flush=lambda: order.append('flush'), recycle=lambda: order.append('recycle'))
        self.assertEqual(order, ['flush', 'recycle'])
        self.assertEqual(guard.peak_rss_mb, 110)
        process.children.assert_called_with(recursive=True)

    def test_recycle_can_recover(self):
        guard = MemoryGuard(100)
        with patch.object(guard, 'rss_mb', side_effect=[120, 50]):
            self.assertEqual(guard.check(recycle=lambda: None), 50)

    def test_real_child_memory_is_counted_and_recovered(self):
        process = subprocess.Popen([sys.executable, '-c',
            "import os,sys; payload=bytearray(64*1024*1024); print('READY',os.getpid(),flush=True); sys.stdin.read()"],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        try:
            ready, native_pid = process.stdout.readline().split()
            self.assertEqual(ready, 'READY')
            guard = MemoryGuard(1500)
            before = guard.rss_mb()
            child_rss = guard.psutil.Process(int(native_pid)).memory_info().rss / 1024 ** 2
            parent_rss = guard.process.memory_info().rss / 1024 ** 2
            self.assertGreaterEqual(before, parent_rss + child_rss - 1)
            guard.limit = before - 20
            recovered = guard.check(recycle=lambda: (guard.psutil.Process(int(native_pid)).terminate(), process.wait(timeout=10)))
            self.assertLess(recovered, guard.limit)
        finally:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=10)
            process.stdin.close()
            process.stdout.close()

    def test_killed_writer_leaves_no_success_and_releases_lock(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            code = ("import os,sys; from common.writer import StreamingWriter, SCHEMA_FIELDS; "
                    "from common.resources import HostLock; from pathlib import Path; "
                    "root=Path(sys.argv[1]); lock=HostLock(root/'host.lock'); lock.__enter__(); "
                    "writer=StreamingWriter(root/'output','laptop'); writer.__enter__(); "
                    "writer.append(dict.fromkeys(SCHEMA_FIELDS)); writer.flush(); "
                    "print('READY',os.getpid(),flush=True); sys.stdin.read()")
            env = dict(__import__('os').environ, PYTHONPATH=str(Path(__file__).resolve().parents[2]))
            child = subprocess.Popen([sys.executable, '-c', code, str(root)], env=env,
                                     stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
            try:
                ready, native_pid = child.stdout.readline().split()
                self.assertEqual(ready, 'READY')
                import psutil
                psutil.Process(int(native_pid)).kill()
                child.wait(timeout=10)
            finally:
                if child.poll() is None:
                    child.kill()
                    child.wait(timeout=10)
                child.stdin.close()
                child.stdout.close()
            self.assertFalse((root / 'output/_SUCCESS_laptop').exists())
            self.assertFalse((root / 'output/products_laptop.json').exists())
            self.assertGreater((root / 'output/_inprogress_products_laptop.json').stat().st_size, 0)
            with HostLock(root / 'host.lock'):
                pass
