import tempfile
import unittest
from pathlib import Path

from silver_dev.safety import check_resources, output_path, verify_file, exclusive_run


class SafetyTests(unittest.TestCase):
    def setUp(self):
        scratch = Path(__file__).resolve().parents[1] / 'runtime' / 'tests'
        scratch.mkdir(parents=True, exist_ok=True)
        self.temp = tempfile.TemporaryDirectory(dir=scratch)
        self.addCleanup(self.temp.cleanup)
        self.workspace = Path(self.temp.name)

    def test_only_runtime_and_reports_accept_outputs(self):
        self.assertEqual(output_path(self.workspace, 'reports/run/result.json'),
                         self.workspace / 'reports/run/result.json')
        for value in ('../data/input.json', 'config/lock.json', 'src/code.py', '.'):
            with self.subTest(value=value), self.assertRaises(ValueError):
                output_path(self.workspace, value)
        with self.assertRaises(ValueError):
            output_path(self.workspace, str(self.workspace / 'runtime' / 'out'))

    def test_ram_shortage_does_not_allow_build_or_spark(self):
        with self.assertRaisesRegex(RuntimeError, 'memory'):
            check_resources(available_memory=3 * 1024**3, free_disk=30 * 1024**3)

    def test_second_job_cannot_hold_same_workspace_lock(self):
        with exclusive_run(self.workspace):
            with self.assertRaisesRegex(RuntimeError, 'already running'):
                with exclusive_run(self.workspace):
                    self.fail('Concurrent job acquired workspace lock')
        with exclusive_run(self.workspace):
            pass

    def test_insufficient_docker_disk_is_rejected(self):
        with self.assertRaisesRegex(RuntimeError, 'disk'):
            check_resources(available_memory=6 * 1024**3, free_disk=5 * 1024**3)
        check_resources(available_memory=4 * 1024**3, free_disk=15 * 1024**3)

    def test_changed_input_cannot_pass_original_hash(self):
        import hashlib
        p = self.workspace / 'input.json'
        p.write_bytes(b'{"id":"001"}\n')
        checksum = hashlib.sha256(p.read_bytes()).hexdigest()
        verify_file(p, checksum, p.stat().st_size)
        p.write_bytes(b'{"id":"002"}\n')
        with self.assertRaisesRegex(ValueError, 'integrity'):
            verify_file(p, checksum, p.stat().st_size)

    def test_missing_file_is_rejected_without_creating_it(self):
        p = self.workspace / 'missing.json'
        with self.assertRaises(FileNotFoundError):
            verify_file(p, '0' * 64, 0)
        self.assertFalse(p.exists())

    def test_redirected_runtime_root_cannot_target_dev_source(self):
        # Model junction resolution without requiring Windows symlink privileges.
        from unittest.mock import patch
        original = Path.resolve
        workspace = self.workspace

        def redirected(path, *args, **kwargs):
            resolved = original(path, *args, **kwargs)
            runtime = workspace / 'runtime'
            if resolved.is_relative_to(runtime):
                return workspace / 'code' / resolved.relative_to(runtime)
            return resolved

        with patch.object(Path, 'resolve', redirected), self.assertRaises(ValueError):
            output_path(workspace, 'runtime/source.py')
