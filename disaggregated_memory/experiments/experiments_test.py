"""Offline checks for experiment configuration and execution boundaries."""
import argparse
import contextlib
import fcntl
import importlib.util
import io
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

SCRIPTS = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location('experiment', SCRIPTS / 'experiment.py')
experiment = importlib.util.module_from_spec(spec)
spec.loader.exec_module(experiment)


class ExperimentsTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='neon-dm-experiments-test-')
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.config = json.loads((SCRIPTS / 'experiment.example.json').read_text())
        # Ensure accidental execution cannot find the real installation.
        self.config['install_root'] = str(self.root / 'missing-install')
        self.config['runtime_root'] = str(self.root / 'runtime')
        self.path = self.root / 'config.json'

    def render(self, profile='3g', policy='noncovering', trial='r1', **options):
        self.path.write_text(json.dumps(self.config))
        out = self.root / f'{profile}-{policy}-{trial}'
        with contextlib.redirect_stdout(io.StringIO()):
            manifest = experiment.render(self.path, profile, policy, trial, out, **options)
        return out, manifest

    def args(self, bundle, **options):
        return argparse.Namespace(**dict({'bundle': str(bundle), 'role': 'primary', 'action': 'run',
            'read': 1, 'write': 0, 'mixed': 0, 'prewarm': None, 'seconds': None,
            'threads': None, 'rand_type': None, 'execute': False, 'results': None}, **options))

    def test_centralized_rat_configuration(self):
        for enabled in (False, True):
            self.config['postgres_settings']['neon.dm_centralized_rat'] = enabled
            out, manifest = self.render(trial='central' if enabled else 'decentral')
            for i in range(len(manifest['memory_nodes'])):
                self.assertEqual('--centralized-rat' in (out / f'memory-{i}.sh').read_text(), enabled)
            for role in ('primary', 'secondary'):
                settings = manifest['endpoints'][role]['postgres_settings']
                self.assertIs(settings['neon.dm_centralized_rat'], enabled)
                spec = json.loads((out / f'{role}.json').read_text())['spec']
                self.assertIn(f'neon.dm_centralized_rat = {"on" if enabled else "off"}\n',
                              spec['cluster']['postgresql_conf'])

    def test_profiles_policies_and_replica_connection(self):
        tenants = set()
        for profile, tables, rows, slots in [('3g', 10, 1000000, 1 << 22), ('64g', 1300, 200000, 1 << 26)]:
            for policy in ['off', 'noncovering', 'covering']:
                out, manifest = self.render(profile, policy)
                self.assertEqual((manifest['tables'], manifest['table_size'], manifest['pvt_slots']), (tables, rows, slots))
                self.assertFalse(manifest['gc'])
                tenants.add(manifest['tenant_id'])
                primary, secondary = [json.loads((out / f'{role}.json').read_text())['spec'] for role in ['primary', 'secondary']]
                self.assertEqual(primary['tenant_id'], secondary['tenant_id'])
                self.assertEqual(primary['timeline_id'], secondary['timeline_id'])
                self.assertEqual(secondary['mode'], 'Replica')
                self.assertEqual(secondary['safekeeper_connstrings'], [])
                self.assertEqual(primary['safekeeper_connstrings'], ['192.0.2.10:5454'])
                conf = secondary['cluster']['postgresql_conf']
                self.assertIn('host=192.0.2.10 port=5454', conf)
                self.assertNotIn('host=192.0.2.11', conf)
                self.assertIn("neon.max_file_cache_size = '1GB'\n", conf)
                self.assertIn("neon.file_cache_size_limit = '1GB'\n", conf)
                self.assertIn(f'neon.dm_pvt_slots = {slots}\n', conf)
                self.assertIn(f'neon.dm_covering = {"on" if policy == "covering" else "off"}\n', conf)
                self.assertIn("neon.dm_nodes = ''" if policy == 'off' else '192.0.2.12:18515', conf)
                self.assertTrue((out / 'setup.sql').is_file())
                for script in out.glob('*.sh'):
                    subprocess.run(['bash', '-n', str(script)], check=True)
        self.assertEqual(len(tenants), 2)

    def test_storage_start_updates_cache_from_restored_configuration(self):
        cli = Path(self.config['install_root']) / 'cargo-target/release-no-debug/neon_local'
        cli.parent.mkdir(parents=True)
        cli.write_text('#!/bin/sh\nexit 0\n')
        cli.chmod(0o755)
        for trial in ['template', 'r1']:
            bundle, manifest = self.render(policy='off', trial=trial)
            config = Path(manifest['storage_dir']) / 'pageserver_1/pageserver.toml'
            config.parent.mkdir(parents=True, exist_ok=True)
            config.write_text('page_cache_size = 8192\nlisten_pg_addr = "0.0.0.0:64000"\n')
            subprocess.run(['bash', str(bundle / 'storage.sh'), 'start'], check=True)
            self.assertEqual(config.read_text(),
                             'page_cache_size = 2097152\nlisten_pg_addr = "0.0.0.0:64000"\n')

    def test_lfc_settings_reach_both_endpoints(self):
        self.config['postgres_settings'].update({'neon.max_file_cache_size': '16GB',
                                                'neon.file_cache_size_limit': '16GB'})
        out, _ = self.render()
        for role in ['primary', 'secondary']:
            settings = json.loads((out / f'{role}.json').read_text())['spec']['cluster']['postgresql_conf']
            self.assertIn("neon.max_file_cache_size = '16GB'\n", settings)
            self.assertIn("neon.file_cache_size_limit = '16GB'\n", settings)

    def test_node_capacity_and_deterministic_trials(self):
        self.config['memory_nodes'].append(dict(self.config['memory_nodes'][0], host='192.0.2.13'))
        _, first = self.render(dm_gib=0.01, gc=True)
        _, same = self.render(dm_gib=0.01, gc=True)
        _, fresh = self.render(trial='r2', dm_gib=0.01)
        self.assertEqual(first['tenant_id'], same['tenant_id'])
        self.assertEqual(first['tenant_id'], fresh['tenant_id'])
        self.assertEqual(first['timeline_id'], fresh['timeline_id'])
        self.assertNotEqual(first['run_id'], fresh['run_id'])
        self.assertTrue(first['gc'])
        self.assertEqual(sum(node['slots'] for node in first['memory_nodes']) * 8192, first['dm_page_bytes'])
        self.assertEqual(sum(node['slot_array_bytes'] for node in first['memory_nodes']), first['dm_slot_array_bytes'])

    def test_dry_run_never_invokes_psql_or_sysbench(self):
        out, manifest = self.render()
        template, _ = self.render(policy='off', trial='template')
        with patch.object(experiment.subprocess, 'Popen', side_effect=AssertionError('unexpected process')), \
             contextlib.redirect_stdout(io.StringIO()) as output:
            experiment.workload(self.args(template, action='prepare'))
            for action in ['run', 'inspect']:
                experiment.workload(self.args(out, action=action))
            experiment.storage_files(self.args(template, action='backup'))
            experiment.storage_files(self.args(out, action='restore'))
        self.assertIn('--threads=64', output.getvalue())
        self.assertIn('--threads=16', output.getvalue())
        self.assertIn('--time=180', output.getvalue())
        self.assertIn('--rand-zipfian-exp=0.8', output.getvalue())
        self.assertFalse((out / 'results').exists())
        command = experiment.sysbench_command(manifest, 'primary', 'mixed', 'run', 30, 16, 'uniform')
        self.assertIn('--rand-type=uniform', command)
        self.assertEqual(Path(command[-2]).name, 'oltp_read_write.lua')

    def test_reject_replica_writes_and_invalid_run_options(self):
        out, manifest = self.render()
        for options in [dict(role='secondary', action='prepare'), dict(role='secondary', write=1),
                        dict(role='secondary', mixed=1), dict(read=-1), dict(seconds=0), dict(threads=0)]:
            with self.subTest(options=options), self.assertRaises(ValueError):
                experiment.workload(self.args(out, **options))
        # Check actual server role even if the user incorrectly labels it primary.
        reply = json.dumps({'sysbench_tables': 10, 'read_only': True, 'pvt_recovery_start': '0/0',
                            'tenant_id': manifest['tenant_id'], 'timeline_id': manifest['timeline_id']})
        with patch.object(experiment.subprocess, 'check_output', return_value=reply), \
             patch.object(experiment.subprocess, 'Popen', side_effect=AssertionError('write started')), \
             contextlib.redirect_stdout(io.StringIO()), self.assertRaisesRegex(ValueError, 'read-only'):
            experiment.workload(self.args(out, execute=True, write=1, prewarm=0))

    def test_backup_and_restore_reuses_independent_data_files(self):
        template, manifest = self.render(policy='off', trial='template')
        trial, other = self.render(policy='covering')
        live, backup = (Path(manifest[key]) for key in ('storage_dir', 'backup_dir'))
        live.mkdir(parents=True)
        paths = ['config', 'pageserver_1/tenants/page.layer', 'safekeepers/sk1/wal',
                 'local_fs_remote_storage/pageserver/layer', 'storage_controller_db/catalog']
        for name in paths:
            path = live / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text('prepared ' + name)
        (template / 'prepared.json').write_text(json.dumps({'dataset': experiment.dataset_identity(manifest)}))
        (template / 'prepared-pvt').mkdir()
        filename = f"{manifest['tenant_id']}-{manifest['timeline_id']}.pvt"
        (template / 'prepared-pvt' / filename).write_bytes(b'test checkpoint')
        self.assertEqual(manifest['timeline_id'], other['timeline_id'])
        with contextlib.redirect_stdout(io.StringIO()):
            experiment.storage_files(self.args(template, action='backup', execute=True))
            for name in paths:
                (live / name).write_text('changed')
            (live / 'extra').write_text('new WAL')
            experiment.storage_files(self.args(trial, action='restore', execute=True))
            self.assertEqual((trial / 'prepared-pvt' / filename).read_bytes(), b'test checkpoint')
            for name in paths:
                self.assertEqual((live / name).read_text(), 'prepared ' + name)
                self.assertEqual((backup / name).read_text(), 'prepared ' + name)
            self.assertFalse((live / 'extra').exists())
            (live / paths[1]).write_text('modified again')
            self.assertEqual((backup / paths[1]).read_text(), 'prepared ' + paths[1])
            experiment.storage_files(self.args(trial, action='restore', execute=True))
            self.assertEqual((live / paths[1]).read_text(), 'prepared ' + paths[1])
            with self.assertRaisesRegex(ValueError, 'already exists'):
                experiment.storage_files(self.args(template, action='backup', execute=True))
            pidfile = live / 'pageserver_1/pageserver.pid'
            with pidfile.open('w') as f:
                fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
                with self.assertRaisesRegex(ValueError, 'still running'):
                    experiment.storage_files(self.args(trial, action='restore', execute=True))

    def test_prepare_and_backup_only_on_template(self):
        trial, _ = self.render()
        template, _ = self.render(policy='off', trial='template')
        with self.assertRaisesRegex(ValueError, 'prepare only'):
            experiment.workload(self.args(trial, action='prepare'))
        with self.assertRaisesRegex(ValueError, 'run a trial'):
            experiment.workload(self.args(template))
        with self.assertRaisesRegex(ValueError, 'backup uses'):
            experiment.storage_files(self.args(trial, action='backup'))

    def test_start_preserves_checkpoint_and_explicit_restore_replaces_it(self):
        bundle, manifest = self.render(policy='covering')
        root = Path(manifest['install_root'])
        for path in [root / 'pg14/bin/pg_ctl', root / 'cargo-target/release-no-debug/compute_ctl']:
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text('#!/bin/sh\nexit ' + ('3' if path.name == 'pg_ctl' else '0') + '\n')
            path.chmod(0o755)
        filename = f"{manifest['tenant_id']}-{manifest['timeline_id']}.pvt"
        (bundle / 'prepared-pvt').mkdir()
        source = bundle / 'prepared-pvt' / filename
        source.write_bytes(b'prepared')
        target = Path(manifest['endpoints']['primary']['postgres_settings']['neon.dm_pvt_directory']) / filename
        command = ['bash', str(bundle / 'primary.sh'), 'start']
        subprocess.run(command, check=True)
        self.assertEqual(target.read_bytes(), b'prepared')
        target.write_bytes(b'checkpoint from this run')
        subprocess.run(command, check=True)
        self.assertEqual(target.read_bytes(), b'checkpoint from this run')
        subprocess.run([*command, '--from-template'], check=True)
        self.assertEqual(target.read_bytes(), b'prepared')

    def test_build_is_dry_by_default(self):
        result = subprocess.run(['bash', str(SCRIPTS / 'build_experiment.sh'),
                                 '--install-root', str(self.root / 'not-created'),
                                 '--neon-source', '/missing/neon', '--pg-source', '/missing/postgres'],
                                capture_output=True, text=True, check=True)
        self.assertIn('release-no-debug', result.stdout)
        self.assertIn('https://github.com/neondatabase/postgres.git', result.stdout)
        self.assertFalse((self.root / 'not-created').exists())

    def test_pg_quoting_and_metrics(self):
        self.assertEqual(experiment.pg_value("options='-c a=b'"), "'options=''-c a=b'''" )
        with self.assertRaises(ValueError):
            experiment.pg_value('bad\nvalue')
        metrics = experiment.metrics('transactions: 900 (30.00 per sec.)\nqueries: 18000 (600.00 per sec.)\n'
                                     'avg: 2.50\n95th percentile: 5.25\n')
        self.assertEqual(metrics, dict(tps=30, qps=600, latency_avg_ms=2.5, latency_p95_ms=5.25))


if __name__ == '__main__':
    unittest.main()
