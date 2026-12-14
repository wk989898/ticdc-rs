#!/usr/bin/env python3
"""Check native test configuration copies and rejection paths without services."""
import contextlib
import copy
import hashlib
import io
import json
import os
from pathlib import Path
import runpy
import sys
import tempfile
import tomllib
from types import SimpleNamespace
import unittest
from unittest.mock import patch

SCRIPTS = Path(__file__).resolve().parents[3] / 'scripts'


class Executed(Exception):
    pass


class TiFlashConfigTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='integration-resource-')
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.wrapper = runpy.run_path(str(SCRIPTS / 'services/tiflash-wrapper.py'))
        self.calls = []
        self.environment = {'OUT_DIR': str(self.root), 'TICDC_TEST_TIFLASH_PROXY_RESERVE_MIB': '0'}

    def invoke(self, args, environment=None, error=Executed):
        def execute(target, argv):
            self.calls.append((target, argv))
            raise Executed()
        before = len(self.calls)
        with patch.object(sys, 'argv', ['tiflash', *args]), \
                patch.dict(os.environ, self.environment if environment is None else environment, clear=True), \
                patch.object(os, 'execv', execute), self.assertRaises(error):
            self.wrapper['main']()
        self.assertEqual(len(self.calls), before + (error is Executed))

    def configs(self, directory):
        directory.mkdir()
        proxy = directory / 'proxy.toml'
        proxy.write_text('[server]\naddr="127.0.0.1:20170"\n'
                         '[storage]\nreserve-space="1GiB"\n'
                         '[rocksdb]\nmax-total-wal-size="64MiB"\n'
                         '[rocksdb.defaultcf]\ncompression-per-level=["zstd", "zstd"]\n'
                         '[raftstore]\nsync-log=true\n')
        main = directory / 'main.toml'
        main.write_text('path="/persistent/db"\n[flash.proxy]\n'
                        'config="proxy.toml"\ndata-dir="/persistent/proxy"\n'
                        'addr="127.0.0.1:20170"\n')
        return main, proxy

    def test_only_requested_overrides_change_and_originals_keep_their_bytes(self):
        for index, (joined, wal) in enumerate((joined, wal) for joined in (False, True)
                                            for wal in (None, '1', '4', '64')):
            with self.subTest(joined=joined, wal=wal):
                main, proxy = self.configs(self.root / str(index))
                originals = {p: (p.read_bytes(), p.stat().st_ino, p.stat().st_mode) for p in (main, proxy)}
                oldmain, oldproxy = (tomllib.loads(p.read_text()) for p in (main, proxy))
                args = ['server', *(['--config-file=' + str(main)] if joined else ['--config-file', str(main)]),
                        '--flag-with-value', 'preserved']
                environment = dict(self.environment)
                if wal is not None:
                    environment['TICDC_TEST_TIFLASH_PROXY_MAX_WAL_MIB'] = wal
                self.invoke(args, environment)
                target, argv = self.calls[-1]
                self.assertEqual(target, '/opt/bin/tiflash')
                self.assertEqual(argv[:2], ['tiflash', 'server'])
                self.assertEqual(argv[-2:], args[-2:])
                effective = Path(argv[2].split('=', 1)[1] if joined else argv[3])
                effective_main = tomllib.loads(effective.read_text())
                effective_proxy_path = Path(effective_main['flash']['proxy']['config'])
                expected = copy.deepcopy(oldproxy)
                expected['storage']['reserve-space'] = '0MB'
                if wal is not None:
                    expected['rocksdb']['max-total-wal-size'] = wal + 'MB'
                self.assertEqual(tomllib.loads(effective_proxy_path.read_text()), expected)
                oldmain['flash']['proxy']['config'] = str(effective_proxy_path)
                self.assertEqual(effective_main, oldmain)
                for p, value in originals.items():
                    self.assertEqual((p.read_bytes(), p.stat().st_ino, p.stat().st_mode), value)
                receipt = json.loads((self.root / 'tiflash-proxy-reserve-overrides.jsonl').read_text().splitlines()[-1])
                self.assertTrue(receipt['original_configs_unchanged'])
                self.assertTrue(receipt['data_directory_unchanged'])
                for path_key, hash_key in (('original_config', 'original_config_sha256'),
                                           ('original_proxy_config', 'original_proxy_sha256'),
                                           ('effective_config', 'effective_config_sha256'),
                                           ('effective_proxy_config', 'effective_proxy_sha256')):
                    self.assertEqual(hashlib.sha256(Path(receipt[path_key]).read_bytes()).hexdigest(), receipt[hash_key])

    def test_version_and_help_do_not_require_resource_environment(self):
        for args in ([], ['version'], ['--help'], ['server', '--help']):
            with self.subTest(args=args):
                self.invoke(args, {})
                self.assertEqual(self.calls[-1], ('/opt/bin/tiflash', ['tiflash', *args]))

    def test_invalid_resource_settings_do_not_write_effective_configs(self):
        for index, value in enumerate(('0', '65', '-1', '4.0', 'invalid')):
            with self.subTest(wal=value):
                main, _ = self.configs(self.root / str(index))
                self.invoke(['server', '--config-file', str(main)],
                            dict(self.environment, TICDC_TEST_TIFLASH_PROXY_MAX_WAL_MIB=value), ValueError)
                self.assertEqual(list(main.parent.glob('*.reserve-*')), [])
        main, _ = self.configs(self.root / 'reserve')
        for environment in ({'OUT_DIR': str(self.root)},
                            dict(self.environment, TICDC_TEST_TIFLASH_PROXY_RESERVE_MIB='1')):
            self.invoke(['server', '--config-file', str(main)], environment, ValueError)
        self.assertFalse((self.root / 'tiflash-proxy-reserve-overrides.jsonl').exists())

    def test_config_must_be_single_regular_owned_file(self):
        main, _ = self.configs(self.root / 'owned')
        link = self.root / 'link.toml'
        link.symlink_to(main)
        vectors = (['server'], ['server', '--config-file'],
                   ['server', '--config-file', str(main), '--config-file=' + str(main)],
                   ['server', '--config-file', str(link)],
                   ['server', '--config-file', str(SCRIPTS / 'services/tiflash-wrapper.py')],
                   ['server', '--config-file', str(self.root / 'absent')])
        for args in vectors:
            with self.subTest(args=args):
                self.invoke(args, error=ValueError)
        self.assertEqual(list(self.root.rglob('*.reserve-*')), [])

    def test_proxy_config_cannot_escape_owned_output(self):
        for index, symlink in enumerate((False, True)):
            with self.subTest(symlink=symlink):
                main, proxy = self.configs(self.root / str(index))
                outside = SCRIPTS / 'services/tiflash-wrapper.py'
                if symlink:
                    proxy.unlink()
                    proxy.symlink_to(outside)
                else:
                    main.write_text('[flash.proxy]\nconfig=' + json.dumps(str(outside)) +
                                    '\ndata-dir="/persistent/proxy"\n')
                self.invoke(['server', '--config-file', str(main)], error=ValueError)
                self.assertEqual(list(main.parent.glob('*.reserve-*')), [])

    def test_toml_roundtrip_preserves_nested_values(self):
        value = {'name': '表\\name', 'fraction': 1.25, 'enabled': True,
                 'some.key': {'quoted"key': ['zstd', 'no', 7]}, 'rocksdb': {'sync-log': True}}
        self.assertEqual(tomllib.loads('\n'.join(self.wrapper['toml'](value))), value)
        with self.assertRaises(ValueError):
            self.wrapper['toml']({'unsupported': float('inf')})
        with self.assertRaises(ValueError):
            self.wrapper['merge']({'rocksdb': 1}, {'rocksdb': {'max-total-wal-size': '4MB'}})


class ResourceArgumentsTest(unittest.TestCase):
    def test_invalid_arguments_fail_before_fixture_verification_or_docker(self):
        with patch.object(sys, 'path', [str(SCRIPTS), *sys.path]):
            runner = runpy.run_path(str(SCRIPTS / 'integration-test.py'))
        main = runner['main']
        vectors = (['--tiflash-proxy-max-wal-mib', '4'],
                   ['--tiflash-proxy-reserve-space-mib', '1'],
                   ['--tiflash-proxy-reserve-space-mib', '0', '--tiflash-proxy-max-wal-mib', '0'],
                   ['--tiflash-proxy-reserve-space-mib', '0', '--tiflash-proxy-max-wal-mib', '65'],
                   ['--ingest-tmpfs-mib', '-1'], ['--ingest-tmpfs-mib', '4096'],
                   ['--source-payload-memory-bytes', '-1'],
                   ['--source-payload-memory-bytes', str((1 << 40) + 1)])
        with patch.dict(main.__globals__, verify=lambda: self.fail('fixtures accessed before validation')):
            for args in vectors:
                with self.subTest(args=args), patch.object(sys, 'argv', ['runner', '--list', *args]), \
                        contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as failure:
                    main()
                self.assertEqual(failure.exception.code, 2)

    def test_checkout_build_rejects_an_executable_from_another_source_digest(self):
        with patch.object(sys, 'path', [str(SCRIPTS), *sys.path]):
            runner = runpy.run_path(str(SCRIPTS / 'integration-test.py'))
        build = runner['build_integration_binary']
        with tempfile.TemporaryDirectory() as directory:
            artifact = Path(directory) / 'custom-target-binary'
            artifact.write_bytes(b'fixture executable')
            destination = Path(directory) / 'staged-binary'
            source = 'a' * 64
            cargo = SimpleNamespace(returncode=0, stdout=json.dumps({
                'reason': 'compiler-artifact', 'executable': str(artifact),
                'target': {'name': 'ticdc-rs'},
            }))
            stamped_version = f'Failpoint Build: true\nIntegration Source SHA-256: {source}\n'
            with patch.dict(build.__globals__, build_source_digest=lambda: source), \
                    patch('subprocess.run', return_value=cargo) as invoked, \
                    patch.dict(build.__globals__, command=lambda *a, **kw: SimpleNamespace(stdout=stamped_version)):
                self.assertEqual(build(destination), source)
                self.assertEqual(destination.read_bytes(), artifact.read_bytes())
                self.assertEqual(invoked.call_args.kwargs['env']['TICDC_RS_INTEGRATION_SOURCE'], source)
                stamped_version = stamped_version.replace(source, 'b' * 64)
                with self.assertRaisesRegex(RuntimeError, 'does not match the current checkout'):
                    build(destination)


class PythonWorkloadTest(unittest.TestCase):
    def test_worker_partition_preserves_all_requested_operations(self):
        root = SCRIPTS.parent / "tests/integration_tests/_utils/workloads"
        with patch.object(sys, 'path', [str(root), *sys.path]):
            fixture = runpy.run_path(str(root / 'ycsb.py'))
        distribute = fixture['distribute']
        self.assertEqual([i for batch in distribute(10001, 12) for i in batch], list(range(10001)))

    def test_large_value_configuration_preserves_requested_dimensions(self):
        root = SCRIPTS.parent / "tests"
        with patch.object(sys, 'path', [str(root / 'integration_tests/_utils/workloads'), *sys.path]):
            fixture = runpy.run_path(str(root / 'integration_tests/_utils/workloads/ycsb.py'))
        properties = fixture['read_properties'](root / 'integration_tests/consistent_replicate_storage_file_large_value/conf/workload', ['mysql.db=fixture'])
        self.assertEqual([properties[name] for name in ('threadcount','recordcount','fieldcount','fieldlength')], ['10','100','1000','15000'])
        self.assertEqual(properties['mysql.db'], 'fixture')


if __name__ == '__main__':
    unittest.main(verbosity=2)
