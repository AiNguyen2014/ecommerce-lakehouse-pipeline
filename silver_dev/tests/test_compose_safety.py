import copy
import unittest
from pathlib import Path

from silver_dev.safety import validate_compose


class ComposeSafetyTests(unittest.TestCase):
    def setUp(self):
        self.workspace = Path(__file__).resolve().parents[1]
        self.inputs = [{'host': str(self.workspace.parent / 'data/processed/fixture.json'),
                        'container': '/bronze/fixture.json'}]
        mounts = [(str(self.workspace / name), target, readonly) for name, target, readonly in (
            ('code', '/workspace/code', True), ('config', '/workspace/config', True),
            ('runtime', '/workspace/runtime', False), ('reports', '/workspace/reports', False),
            ('runtime/tmp', '/tmp', False))]
        mounts.append((self.inputs[0]['host'], self.inputs[0]['container'], True))
        self.config = {'name': 'silver-dev', 'services': {'smoke': {
            'image': 'silver-dev-spark:3.5.7-iceberg1.10.0-b1', 'user': '185:185',
            'read_only': True, 'network_mode': 'none', 'cpus': 2,
            'hostname': 'silver-dev-smoke', 'extra_hosts': ['silver-dev-smoke=127.0.0.1'],
            'mem_limit': 3758096384, 'memswap_limit': 3758096384, 'pids_limit': 256,
            'cap_drop': ['ALL'], 'security_opt': ['no-new-privileges:true'],
            'logging': {'driver': 'none'},
            'volumes': [{'type': 'bind', 'source': src, 'target': dest, 'read_only': ro,
                         'bind': {'create_host_path': False}} for src, dest, ro in mounts]}}}

    def test_development_mounts_pass(self):
        validate_compose(self.config, self.workspace, self.inputs)

    def test_compose_v5_decimal_byte_strings_are_validated_numerically(self):
        service = self.config['services']['smoke']
        service['mem_limit'] = '3758096384'
        service['memswap_limit'] = '3758096384'
        validate_compose(self.config, self.workspace, self.inputs)
        service['mem_limit'] = '8589934592'
        with self.assertRaises(ValueError):
            validate_compose(self.config, self.workspace, self.inputs)

    def test_bronze_writable_and_extra_production_mount_rejected(self):
        for mutate in ('writable_bronze', 'extra_mount'):
            config = copy.deepcopy(self.config)
            volumes = config['services']['smoke']['volumes']
            if mutate == 'writable_bronze':
                volumes[-1]['read_only'] = False
            else:
                volumes.append({'type': 'bind', 'source': str(self.workspace.parent),
                                'target': '/repo', 'read_only': False})
            with self.subTest(mutate=mutate), self.assertRaises(ValueError):
                validate_compose(config, self.workspace, self.inputs)

    def test_network_or_privilege_bypass_rejected(self):
        for patch in ({'network_mode': 'host'}, {'privileged': True}, {'ports': ['4040:4040']},
                      {'read_only': False}, {'user': '0:0'}, {'cap_add': ['SYS_ADMIN']},
                      {'volumes_from': ['airflow-scheduler']}, {'mem_limit': 8 * 1024**3}):
            config = copy.deepcopy(self.config)
            config['services']['smoke'].update(patch)
            with self.subTest(patch=patch), self.assertRaises(ValueError):
                validate_compose(config, self.workspace, self.inputs)

    def test_hostname_must_resolve_to_loopback_without_external_network(self):
        config = copy.deepcopy(self.config)
        config['services']['smoke']['extra_hosts'] = ['silver-dev-smoke=8.8.8.8']
        with self.assertRaises(ValueError):
            validate_compose(config, self.workspace, self.inputs)
