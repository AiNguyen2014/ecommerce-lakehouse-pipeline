import copy
from pathlib import Path
import unittest
from unittest.mock import patch

from silver_dev import lab


class LearningLabTests(unittest.TestCase):
    def setUp(self):
        self.inputs = [{'host': str(lab.WORKSPACE.parent / 'data/processed/test.json'),
                        'container': '/bronze/test.json'}]
        mounts = [(lab.WORKSPACE / name, target, ro) for name, target, ro in (
            ('learning', '/workspace/learning', True), ('config', '/workspace/config', True),
            ('runtime/lab', '/workspace/runtime', False), ('runtime/lab/tmp', '/tmp', False))]
        mounts.append((Path(self.inputs[0]['host']), '/bronze/test.json', True))
        self.config = {'name': 'silver-learning', 'networks': {'learning': {'internal': True}},
          'services': {'lab': {'image': 'silver-dev-spark:3.5.7-iceberg1.10.0-b1',
            'user': '185:185', 'read_only': True, 'cpus': 2, 'mem_limit': '3758096384',
            'memswap_limit': '3758096384', 'pids_limit': 256,
            'cap_drop': ['ALL'], 'security_opt': ['no-new-privileges:true'],
            'networks': {'learning': {}},
            'ports': [{'host_ip': '127.0.0.1', 'published': '4040', 'target': 4040, 'protocol': 'tcp'}],
            'volumes': [{'type': 'bind', 'source': str(p.resolve()), 'target': target,
                         'read_only': ro, 'bind': {'create_host_path': False}} for p, target, ro in mounts]}}}

    def test_local_ui_and_explicit_mounts_pass(self):
        lab.validate_config(self.config, self.inputs)

    def test_public_port_extra_port_and_external_network_rejected(self):
        mutations = [lambda c: c['services']['lab']['ports'][0].update(host_ip='0.0.0.0'),
                     lambda c: c['services']['lab']['ports'].append({'target': 8080}),
                     lambda c: c['networks']['learning'].update(internal=False),
                     lambda c: c['services']['lab'].update(privileged=True)]
        for mutate in mutations:
            config = copy.deepcopy(self.config)
            mutate(config)
            with self.assertRaises(ValueError):
                lab.validate_config(config, self.inputs)

    def test_bronze_writable_or_smoke_warehouse_mount_rejected(self):
        for mode in ('bronze_write', 'shared_runtime'):
            config = copy.deepcopy(self.config)
            mounts = config['services']['lab']['volumes']
            if mode == 'bronze_write':
                mounts[-1]['read_only'] = False
            else:
                mounts[2]['source'] = str(lab.WORKSPACE / 'runtime')
            with self.assertRaises(ValueError):
                lab.validate_config(config, self.inputs)

    def test_shell_and_check_do_not_start_docker_when_ram_fails(self):
        for action in (lab.shell, lab.check):
            with patch.object(lab, 'preflight', side_effect=RuntimeError('memory')), \
                    patch.object(lab.subprocess, 'run') as docker:
                with self.assertRaisesRegex(RuntimeError, 'memory'):
                    action()
                docker.assert_not_called()
