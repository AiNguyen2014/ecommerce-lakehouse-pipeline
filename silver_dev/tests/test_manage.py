import unittest
from unittest.mock import patch

from silver_dev import manage


class LaunchGuardTests(unittest.TestCase):
    def test_build_does_not_call_docker_when_ram_gate_fails(self):
        with patch.object(manage, 'preflight', side_effect=RuntimeError('memory')), \
                patch.object(manage, 'run_logged') as docker:
            with self.assertRaisesRegex(RuntimeError, 'memory'):
                manage.build()
            docker.assert_not_called()

    def test_smoke_does_not_call_docker_when_ram_gate_fails(self):
        with patch.object(manage, 'preflight', side_effect=RuntimeError('memory')), \
                patch.object(manage, 'run_logged') as docker:
            with self.assertRaisesRegex(RuntimeError, 'memory'):
                manage.smoke()
            docker.assert_not_called()
