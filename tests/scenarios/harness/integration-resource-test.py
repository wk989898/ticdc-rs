#!/usr/bin/env python3
"""Check native test configuration copies and rejection paths without services."""
import contextlib
import copy
from datetime import datetime, timedelta, timezone
import hashlib
import io
import json
import os
from pathlib import Path
import runpy
import signal
import subprocess
import sys
import tempfile
import time
import tomllib
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, patch

SCRIPTS = Path(__file__).resolve().parents[3] / 'scripts'


class Executed(Exception):
    pass


class SharedSchemaGuardTest(unittest.TestCase):
    def setUp(self):
        self.guard = runpy.run_path(str(SCRIPTS.parent / 'tests/integration_tests/tidb_shared_schema_guard/run.py'))

    def test_requires_the_selected_kernel_and_full_commit(self):
        commit = 'a7' * 20
        version = f'Git Commit Hash: {commit}\nKernel Type: Next Generation\n'
        read = self.guard['build_commit']
        self.assertEqual(read(version, 'Next Generation'), commit)
        with self.assertRaisesRegex(ValueError, 'Classic'):
            read(version, 'Classic')
        with self.assertRaisesRegex(ValueError, 'commit hash'):
            read(version.replace(commit, commit[:10]), 'Next Generation')

    def test_only_an_exact_master_ref_can_skip_the_compare_api(self):
        compare = self.guard['compare_master']
        case = MagicMock()
        commit = 'ab' * 20
        tip = f'{commit}\trefs/heads/master\n'
        case.result.return_value = SimpleNamespace(returncode=0, stdout=tip)
        self.assertEqual(compare(case, commit), {'status': 'identical'})
        case.call.assert_not_called()
        case.call.return_value = '{"status":"diverged"}'
        for code, output in [(0, tip.replace(commit, 'cd' * 20)), (0, tip + tip),
                             (0, tip.replace('master', 'other')), (124, tip)]:
            case.result.return_value = SimpleNamespace(returncode=code, stdout=output)
            self.assertEqual(compare(case, commit), {'status': 'diverged'})
            self.assertIn(f'/compare/{commit}...master?per_page=1', case.call.call_args.args[-1])

    def test_only_the_first_missing_commit_starts_the_freshness_window(self):
        check = self.guard['check_freshness']
        now = datetime(2026, 1, 2, tzinfo=timezone.utc)
        check({'status': 'identical'}, now)
        comparison = {'status': 'ahead', 'commits': [
            {'commit': {'committer': {'date': '2026-01-01T00:00:00Z'}}},
            {'commit': {'committer': {'date': '2026-01-02T00:00:00Z'}}},
        ]}
        check(comparison, now)
        with self.assertRaisesRegex(ValueError, 'outdated'):
            check(comparison, now + timedelta(seconds=1))
        with self.assertRaisesRegex(ValueError, 'diverged'):
            check({'status': 'diverged'}, now)

    def test_compares_field_sets_and_rejects_missing_structs(self):
        check = self.guard['check_fields']
        actual = {key: list(reversed(fields)) for key, fields in self.guard['EXPECTED'].items()}
        check(actual)
        prefix = self.guard['MODEL']
        actual[prefix + 'IndexColumn'].remove('Length')
        actual[prefix + 'IndexColumn'].append('NewField')
        del actual[prefix + 'TableInfo']
        with self.assertRaises(AssertionError) as failure:
            check(actual)
        for detail in ('Length', 'NewField', 'missing DWARF struct ' + prefix + 'TableInfo'):
            self.assertIn(detail, str(failure.exception))


class ClusterStartupTest(unittest.TestCase):
    def start(self, wrapper, implementation, nextgen, success_on):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            attempts = root / 'attempts'
            stub = root / implementation
            stub.write_text(
                '#!/bin/bash\n'
                'echo start >> "$ATTEMPTS"\n'
                'if [[ $(wc -l < "$ATTEMPTS") -ge $SUCCESS_ON ]]; then exit 0; fi\n'
                'exit 17\n'
            )
            stub.chmod(0o755)
            env = dict(os.environ, PATH=f"{root}:{os.environ['PATH']}", NEXT_GEN=str(nextgen),
                       ATTEMPTS=str(attempts), SUCCESS_ON=str(success_on))
            command = SCRIPTS.parent / 'tests/integration_tests/_utils' / wrapper
            result = subprocess.run([command, '--workdir', tmp, '--retry', '2'],
                                    env=env, text=True, capture_output=True, timeout=5)
            return result.returncode, len(attempts.read_text().splitlines())

    def test_cluster_startup_returns_the_last_attempt_status(self):
        for wrapper, implementation, nextgen in [
            ('start_tidb_cluster_classic', 'start_tidb_cluster_impl', 0),
            ('start_tls_tidb_cluster', 'start_tls_tidb_cluster_impl_classic', 0),
            ('start_tls_tidb_cluster', 'start_tls_tidb_cluster_impl_nextgen', 1),
        ]:
            with self.subTest(implementation=implementation):
                self.assertEqual(self.start(wrapper, implementation, nextgen, 1), (0, 1))
                self.assertEqual(self.start(wrapper, implementation, nextgen, 2), (0, 2))
                self.assertEqual(self.start(wrapper, implementation, nextgen, 3), (17, 2))


class CaptureReadinessTest(unittest.TestCase):
    def start(self, mode):
        script = SCRIPTS.parent / 'tests/integration_tests/_utils/run_cdc_server'
        # Exercise the real launcher with a live child and a simulated HTTP peer.
        program = r"""
            mode=$1
            server() {
                if [[ $mode == exit ]]; then return 19; fi
                echo "$BASHPID" > child.pid
                exec sleep 15
            }
            curl() {
                if [[ $mode == exit ]]; then return 7; fi
                if [[ ${*: -1} == */status ]]; then
                    [[ -s child.pid ]] || return 7
                    pid=$(<child.pid)
                    if [[ $mode == occupied ]]; then pid=$$; fi
                    printf '{"pid":%s}\n' "$pid"
                else
                    printf 200
                fi
            }
            sleep() { command sleep 0.02; }
            trap 'kill "$!" 2>/dev/null || true; wait "$!" 2>/dev/null || true' EXIT
            source "$2" --workdir "$3" --binary server
        """
        with tempfile.TemporaryDirectory() as tmp:
            return subprocess.run(['bash', '-c', program, 'test', mode, str(script), tmp],
                                  capture_output=True, text=True, timeout=5)

    def test_only_the_launched_capture_can_report_ready(self):
        ready = self.start('ready')
        self.assertEqual(ready.returncode, 0, ready.stderr)
        self.assertIn('TiCDC ready on 127.0.0.1:8300', ready.stdout)
        other = self.start('occupied')
        self.assertEqual(other.returncode, 1)
        self.assertIn('Unexpected TiCDC PID', other.stderr)

    def test_capture_exit_fails_startup_before_the_probe_timeout(self):
        result = self.start('exit')
        self.assertEqual(result.returncode, 1)
        self.assertIn('exited before readiness', result.stderr)
        self.assertIn('exit 19', result.stderr)

    def test_ddl_pass_failover_restarts_the_dispatcher_node_in_every_phase(self):
        root = SCRIPTS.parent / 'tests/integration_tests'
        with patch.object(sys, 'path', [str(root / '_utils/workloads'), *sys.path]):
            workload = runpy.run_path(str(root / 'fail_over_ddl_J/run.py'))
        for name in ('drop_database', 'drop_table', 'rename_table', 'truncate_table'):
            phase = workload[name]
            case = MagicMock(sink='mysql')
            with self.subTest(name=name), patch.dict(phase.__globals__, prepare=MagicMock(),
                                                      time=MagicMock(), wait_sql=MagicMock()), \
                    contextlib.redirect_stdout(io.StringIO()):
                phase(case)
                case.call.assert_any_call('get_cdc_pid', '127.0.0.1', 8301, capture=True)
                case.server.assert_called_with('--logsuffix', '1-2', '--addr', '127.0.0.1:8301')


class SyncedStatusFenceTest(unittest.TestCase):
    def setUp(self):
        root = SCRIPTS.parent / 'tests/integration_tests/_utils/workloads'
        self.check = runpy.run_path(str(root / 'synced_status.py'))['check_pd_loss']
        case = runpy.run_path(str(root / 'harness.py'))['Case']
        self.case = case.__new__(case)
        self.case.env = dict(CDC_HOST='127.0.0.1', CDC_PORT='8300', KEYSPACE_NAME='default',
                             UP_PD_PORT_1='2379', UP_PD_PORT_2='2381', UP_PD_PORT_3='2383')
        self.case.work = Path(self.enterContext(tempfile.TemporaryDirectory()))
        (self.case.work / 'cdc.log').write_text(
            'became coordinator\nPD unavailable after local fence\ncoordinator tasks stopped\nserver closed\n')
        self.case.kill_process_by_ports = MagicMock()
        self.case.call = MagicMock(side_effect=self.call)
        self.pid = '123'
        self.response = '{"error_code":"CDC:ErrPDEtcdAPIError"}\n500'
        self.read_status = '503'
        self.exists = self.enterContext(patch.object(Path, 'exists', autospec=True, return_value=True))
        self.enterContext(patch.object(time, 'sleep'))

    def call(self, command, *args, **kwargs):
        if command == 'get_cdc_pid':
            return self.pid
        if command == 'curl':
            return self.response if '/synced?' in args[-1] else self.read_status
        self.assertIn(command, ('check_logs', 'check_logs_contains'))

    def test_requires_a_live_pid_before_stopping_pd(self):
        for pid in ('', 'null', '0', '1', '-1'):
            self.pid = pid
            with self.subTest(pid=pid), self.assertRaisesRegex(AssertionError, 'invalid capture PID'):
                self.check(self.case, 'test-1')
        self.pid = '123'
        self.exists.return_value = False
        with self.assertRaisesRegex(AssertionError, 'before PD loss'):
            self.check(self.case, 'test-1')
        self.case.kill_process_by_ports.assert_not_called()

    def test_rejects_detached_or_stale_coordinator_shutdown(self):
        for tail in ('server closed', 'server closed\ncoordinator tasks stopped',
                     'coordinator tasks stopped\nserver closed\ncoordinator scheduling: transport error',
                     'coordinator tasks stopped\nbecame coordinator\nserver closed'):
            with self.subTest(tail=tail), self.assertRaisesRegex(AssertionError, 'coordinator'):
                (self.case.work / 'cdc.log').write_text('became coordinator\nPD unavailable after local fence\n' + tail)
                self.exists.side_effect = [True, False]
                self.check(self.case, 'test-1')

    def test_rejects_stale_status_and_successful_reads(self):
        self.read_status = '200'
        with self.assertRaisesRegex(AssertionError, 'changefeed read'):
            self.check(self.case, 'test-1')
        for response in ('{"synced":true}\n200', '{"error_code":"other"}\n500',
                         '{"error_code":"CDC:ErrPDEtcdAPIError","synced":false}\n500',
                         '{"error_code":"CDC:ErrPDEtcdAPIError"}\n200'):
            self.response = response
            with self.subTest(response=response), self.assertRaisesRegex(AssertionError, 'unexpected synced response'):
                self.check(self.case, 'test-1')

    def test_diagnostics_do_not_replace_exit(self):
        with self.assertRaisesRegex(AssertionError, '45 attempts'):
            self.check(self.case, 'test-1')
        self.exists.side_effect = [True, True, False]
        with contextlib.redirect_stdout(io.StringIO()):
            self.check(self.case, 'test-1')
        self.exists.assert_called_with(Path('/proc/123'))
        self.case.kill_process_by_ports.assert_called_with('[p]d-server', '2379', '2381', '2383')
        self.case.call.assert_any_call('check_logs_contains', self.case.work, 'server closed')


class CaptureStopTest(unittest.TestCase):
    def stop(self, mode):
        script = SCRIPTS.parent / 'tests/integration_tests/_utils/kill_cdc_pid'
        # Exercise both sides of the ps/kill race without signalling a real PID.
        program = r"""
            mode=$1
            checks=0
            exec 3>&1
            ps() {
                ((checks += 1))
                [[ $mode != gone && ($checks == 1 || $mode == denied || $mode == stuck) ]]
            }
            kill() {
                echo "signal $1" >&3
                if [[ $mode == denied || $mode == race ]]; then
                    echo "delivery failed" >&2
                    return 1
                fi
            }
            sleep() { :; }
            source "$2" 123
        """
        return subprocess.run(['bash', '-c', program, 'test', mode, str(script)],
                              capture_output=True, text=True, timeout=5)

    def test_exited_capture_never_gets_an_extra_signal(self):
        for mode, signals in [('gone', 0), ('during_wait', 1), ('race', 1)]:
            with self.subTest(mode=mode):
                result = self.stop(mode)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(result.stderr, '')
                self.assertEqual(result.stdout.count('signal 123'), signals)
                self.assertIn('process 123 already exit', result.stdout)

    def test_live_capture_signal_failure_and_timeout_are_errors(self):
        denied = self.stop('denied')
        self.assertEqual(denied.returncode, 1)
        self.assertIn('delivery failed', denied.stderr)
        stuck = self.stop('stuck')
        self.assertEqual(stuck.returncode, 1)
        self.assertEqual(stuck.stdout.count('signal 123'), 60)
        self.assertIn('timeout', stuck.stdout)


class TiFlashReadinessTest(unittest.TestCase):
    def readiness(self, ready_on, alive=True):
        script = SCRIPTS.parent / 'tests/integration_tests/_utils/check_tiflash_ready'
        # Advance the shell's clock without sleeping. The probe still needs
        # to succeed, even if the process stayed alive for the full minute.
        command = '''
            probes=0
            i=60
            sleep() { SECONDS=$((SECONDS + $1)); }
            curl() {
                [[ "$*" == *"--max-time 2"* && "$*" == *":17000/metrics" ]] || exit 2
                probes=$((probes + 1))
                ((probes >= ready_on))
            }
            source "$1" "$2" "$3"
        '''
        with tempfile.TemporaryDirectory() as logs:
            (Path(logs) / 'error.log').write_text('startup diagnostic\n')
            return subprocess.run(
                ['bash', '-c', command, 'readiness', script,
                 str(os.getpid()) if alive else '2147483647', logs],
                env={**os.environ, 'ready_on': str(ready_on)}, text=True,
                capture_output=True, timeout=5,
            )

    def test_slow_metrics_can_become_ready_after_tidb_startup(self):
        result = self.readiness(12)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('TiFlash metrics ready', result.stdout)

    def test_missing_metrics_fail_at_the_deadline(self):
        result = self.readiness(100)
        self.assertEqual(result.returncode, 1)
        self.assertIn('startup diagnostic', result.stdout)
        self.assertIn('Failed to start TiFlash', result.stderr)

    def test_exited_process_cannot_be_masked_by_a_responding_endpoint(self):
        result = self.readiness(1, alive=False)
        self.assertEqual(result.returncode, 1)
        self.assertIn('Failed to start TiFlash', result.stderr)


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


class IntegrationInventoryTest(unittest.TestCase):
    def test_verify_rejects_orphans_and_unregistered_cases(self):
        with patch.object(sys, 'path', [str(SCRIPTS), *sys.path]):
            verify = runpy.run_path(str(SCRIPTS / 'integration-test.py'))['verify']
        with tempfile.TemporaryDirectory() as directory, patch.dict(verify.__globals__, ROOT=Path(directory)):
            suite = Path(directory) / "tests/integration_tests"
            (suite / "first/conf").mkdir(parents=True)
            (suite / "second").mkdir()
            (suite / "second/run.py").touch()
            (suite / "nextgen-profiles.json").write_text('{"mysql":["second"]}')
            profiles = suite / "classic-profiles.json"
            profiles.write_text('{"mysql":[],"kafka":[],"storage":[],"pulsar":[]}')
            with self.assertRaisesRegex(ValueError, "missing run.py.*first"):
                verify()
            (suite / "first/run.py").touch()
            with self.assertRaisesRegex(ValueError, "profiles disagree.*first"):
                verify()
            profiles.write_text('{"mysql":["first"],"kafka":[],"storage":[],"pulsar":[]}')
            result = verify()
            self.assertEqual(result["python_entrypoints"], 2)
            self.assertEqual(result["classic_profiles"], 1)
            self.assertEqual(result["nextgen_cases"], 1)

    def test_nextgen_build_and_case_selection(self):
        with patch.object(sys, 'path', [str(SCRIPTS), *sys.path]):
            build = runpy.run_path(str(SCRIPTS / 'integration-test.py'))['build_integration_binary']
        entry = runpy.run_path(str(SCRIPTS.parent / "tests/integration_tests/run.py"))
        cases = entry["cases"]
        self.assertIn("cmek_keyspace", cases("mysql", ["--nextgen"]))
        self.assertNotIn("cmek_keyspace", cases("mysql", []))
        self.assertEqual(cases("kafka", ["--nextgen"]), [])
        with patch.dict(build.__globals__, build_source_digest=lambda: "source"), \
                patch("subprocess.run", side_effect=Executed) as cargo, self.assertRaises(Executed):
            build(Path("unused"), nextgen=True)
        self.assertIn("failpoints,nextgen", cargo.call_args.args[0])
        with patch.dict(build.__globals__, build_source_digest=lambda: "source"), \
                patch("subprocess.run", side_effect=Executed) as cargo, self.assertRaises(Executed):
            build(Path("unused"), sorter_txn=True)
        self.assertIn("failpoints,sorter-txn", cargo.call_args.args[0])


class ResourceArgumentsTest(unittest.TestCase):
    def test_invalid_arguments_fail_before_fixture_verification_or_docker(self):
        with patch.object(sys, 'path', [str(SCRIPTS), *sys.path]):
            runner = runpy.run_path(str(SCRIPTS / 'integration-test.py'))
        main = runner['main']
        vectors = (['--tiflash-proxy-max-wal-mib', '4'],
                   ['--tiflash-proxy-reserve-space-mib', '1'],
                   ['--tiflash-proxy-reserve-space-mib', '0', '--tiflash-proxy-max-wal-mib', '0'],
                   ['--tiflash-proxy-reserve-space-mib', '0', '--tiflash-proxy-max-wal-mib', '65'],
                   ['--ingest-tmpfs-mib', '-1'], ['--ingest-tmpfs-mib', '4096'])
        with patch.dict(main.__globals__, verify=lambda: self.fail('fixtures accessed before validation')):
            for args in vectors:
                with self.subTest(args=args), patch.object(sys, 'argv', ['runner', '--list', *args]), \
                        contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as failure:
                    main()
                self.assertEqual(failure.exception.code, 2)

    def test_mixed_suite_pins_a_build_for_each_sorter_layout(self):
        with patch.object(sys, 'path', [str(SCRIPTS), *sys.path]):
            main = runpy.run_path(str(SCRIPTS / 'integration-test.py'))['main']
        builds = []
        runs = []

        def build(path, *, nextgen, sorter_txn):
            builds.append(sorter_txn)
            path.write_text(str(sorter_txn))
            return "source"

        def run_case(args, case, image_id):
            runs.append((case, args.binary.read_text()))
            return {"passed": True}

        with tempfile.TemporaryDirectory() as directory:
            cases = ["simple", "ordered_transactions", "simple"]
            argv = ["runner", "--sink", "mysql", "--out-dir", directory, "--bin-dir", directory]
            for case in cases:
                argv.extend(["--case", case])
            with patch.object(sys, "argv", argv), patch.dict(
                main.__globals__, verify=lambda: None, classic_profiles=lambda: {"mysql": cases},
                upstream=MagicMock(), command=lambda *a, **kw: SimpleNamespace(stdout="Kernel Type: Classic"),
                build_integration_binary=build, run_case=run_case,
            ):
                main()
        self.assertCountEqual(builds, [False, True])
        self.assertEqual(runs, [("simple", "False"), ("ordered_transactions", "True"), ("simple", "False")])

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


class SyncpointReadinessTest(unittest.TestCase):
    def setUp(self):
        root = SCRIPTS.parent / 'tests/integration_tests'
        with patch.object(sys, 'path', [str(root / '_utils/workloads'), *sys.path]):
            workload = runpy.run_path(str(root / 'in_flight_syncpoint_during_scheduling/run.py'))
        self.wait = workload['wait_for_syncpoint']
        self.check_merge = workload['check_merge_snapshot']
        self.case = workload['Case'].__new__(workload['Case'])
        self.query = MagicMock()
        self.enterContext(patch.dict(self.wait.__globals__, rows=self.query, connect=MagicMock()))
        self.sleep = self.enterContext(patch.object(time, 'sleep'))

    def test_merge_snapshots_require_all_seed_rows_at_the_selected_timestamp(self):
        expected = ((1, 1), (2, 2), (3, 3))
        self.query.side_effect = [(), expected, (), (), (), ((1, 1), (2, 2), (3, 4))]
        self.check_merge('UP', '123')
        for timestamp in ('456', '789'):
            with self.assertRaisesRegex(AssertionError, f'unexpected DOWN merge rows at {timestamp}'):
                self.check_merge('DOWN', timestamp)
        for index, timestamp in enumerate(('123', '456', '789')):
            select_snapshot, read_rows = self.query.call_args_list[2 * index:2 * index + 2]
            self.assertEqual(select_snapshot.args[1:], ('SET @@tidb_snapshot=%s', (timestamp,)))
            self.assertIs(select_snapshot.args[0], read_rows.args[0])
            self.assertIn('sp_move.t_merge', read_rows.args[1])

    def test_waits_for_the_table_then_reads_the_exact_mapping_once_published(self):
        self.query.side_effect = [(), ((1,),), (), ((1,),), (('456',),)]
        self.assertEqual(self.wait(self.case, 'test', '123'), '456')
        calls = self.query.call_args_list
        self.assertIn('information_schema.tables', calls[0].args[1])
        for query in (calls[2], calls[4]):
            self.assertIn('WHERE changefeed=%s AND primary_ts=%s', query.args[1])
            self.assertEqual(query.args[2], ('default/test', '123'))
        self.assertEqual(self.sleep.call_count, 2)

    def test_table_creation_and_mapping_share_one_retry_budget(self):
        self.query.side_effect = [()] * 119 + [((1,),), ()]
        with self.assertRaisesRegex(AssertionError, '120 attempts'):
            self.wait(self.case, 'test', '123')
        self.assertEqual(self.sleep.call_count, 119)

    def test_rejects_invalid_timestamps_and_propagates_query_errors(self):
        self.query.side_effect = [((1,),), (('0',),)]
        with self.assertRaisesRegex(AssertionError, 'invalid secondary timestamp'):
            self.wait(self.case, 'test', '123')
        self.query.side_effect = [((1,),), RuntimeError('query failed')]
        with self.assertRaisesRegex(RuntimeError, 'query failed'):
            self.wait(self.case, 'test', '123')
        self.sleep.assert_not_called()


class TTLAttributesTest(unittest.TestCase):
    def setUp(self):
        root = SCRIPTS.parent / 'tests/integration_tests'
        with patch.object(sys, 'path', [str(root / '_utils/workloads'), *sys.path]):
            workload = runpy.run_path(str(root / 'ddl_attributes/run.py'))
        self.parse = workload['ttl_options']
        self.expected = workload['expected_downstream_ttl']

    def definition(self, interval, enabled='ON'):
        return self.parse(f"CREATE TABLE t (...) /*T![ttl] TTL=`t` + INTERVAL 1 DAY */ "
                          f"/*T![ttl] TTL_ENABLE='{enabled}' */ /*T![ttl] TTL_JOB_INTERVAL='{interval}' */")

    def source(self, default):
        return dict(ttl_t1=self.definition(default), ttl_t2=self.definition(default), ttl_t3=self.definition(default),
                    ttl_t4=[], ttl_t5=self.definition('7h'))

    def test_ttl_keeps_the_source_interval_but_disables_expiry(self):
        for interval in ('1h', '24h'):
            result = self.expected(self.source(interval))
            for table in ('ttl_t1', 'ttl_t2', 'ttl_t3'):
                self.assertEqual(result[table], self.definition(interval, 'OFF'))
            self.assertEqual(result['ttl_t4'], [])
            self.assertEqual(result['ttl_t5'], self.definition('7h', 'OFF'))

    def test_ttl_rejects_missing_or_inconsistent_upstream_clauses(self):
        for name, invalid in [('ttl_t1', []), ('ttl_t2', self.definition('1h')),
                              ('ttl_t3', self.definition('24h', 'OFF')), ('ttl_t4', self.definition('24h')),
                              ('ttl_t5', self.definition('24h'))]:
            with self.subTest(name=name), self.assertRaises(AssertionError):
                self.expected({**self.source('24h'), name: invalid})


class ConsumerReplayTest(unittest.TestCase):
    utils = SCRIPTS.parent / 'tests/integration_tests/_utils'

    def test_concurrent_rename_cannot_overtake_an_index_missed_by_the_listing(self):
        with patch.object(sys, 'path', [str(self.utils / 'workloads'), *sys.path]):
            import storage_consumer as consumer

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = consumer.Directory(root)
            metadata = root / 'metadata'
            metadata.write_text('{"checkpoint-ts":10}')
            rows = root / 'db/old/10'
            (rows / 'meta').mkdir(parents=True)
            ddl = root / 'db/new/meta/schema_20_1.json'
            ddl.parent.mkdir(parents=True)
            events = []

            def list_keys():
                # The scanner has already visited old/ when the sink publishes
                # the last DELETE, the rename and finally its checkpoint.
                keys = store.keys()
                if not ddl.exists():
                    (rows / 'CDC_01.json').write_text('{"_tidb":{"commitTs":15}}')
                    (rows / 'meta/CDC.index').write_text('CDC_01.json')
                    ddl.write_text('{"Schema":"db","Query":"RENAME TABLE old TO new"}')
                    metadata.write_text('{"checkpoint-ts":20}')
                    keys.add(ddl.relative_to(root).as_posix())
                return keys

            stop = MagicMock()
            stop.is_set.side_effect = [False, False, False, True]
            storage = SimpleNamespace(keys=list_keys, open=store.open)
            with (patch.object(consumer, 'Apply') as apply,
                  patch.object(consumer, 'decode', return_value=[{'type': 'row', 'kind': 'delete'}])):
                apply.return_value.write.side_effect = lambda e, **kw: events.append(e['kind'])
                apply.return_value.ddl.side_effect = lambda db, sql: events.append(sql)
                consumer.replay(storage, None, {}, {}, root, stop, 0)
            self.assertEqual(events, ['delete', 'RENAME TABLE old TO new'])

    def test_concurrent_create_database_conflict_is_rechecked_only_once(self):
        with patch.object(sys, 'path', [str(self.utils / 'workloads'), *sys.path]):
            from sql_replay import Apply

        class OperationalError(Exception):
            pass

        class ProgrammingError(Exception):
            pass

        errors = SimpleNamespace(OperationalError=OperationalError, ProgrammingError=ProgrammingError)
        apply = Apply.__new__(Apply)
        apply.db = MagicMock()
        apply.columns = {}
        execute = apply.db.cursor.return_value.__enter__.return_value.execute
        with patch.dict(sys.modules, {'pymysql.err': errors}):
            execute.side_effect = [OperationalError(8028), ProgrammingError(1007)]
            apply.ddl('', 'CREATE DATABASE db')
            self.assertEqual(execute.call_count, 2)
            for code, query, expected in [(8028, 'CREATE DATABASE db', 2), (8028, 'DROP DATABASE db', 1),
                                          (1044, 'CREATE DATABASE db', 1)]:
                with self.subTest(code=code, query=query):
                    execute.reset_mock()
                    execute.side_effect = OperationalError(code)
                    with self.assertRaises(OperationalError):
                        apply.ddl('', query)
                    self.assertEqual(execute.call_count, expected)

    def test_gbk_and_vector_changefeeds_and_consumer_use_the_requested_sink(self):
        with patch.object(sys, 'path', [str(self.utils / 'workloads'), *sys.path]):
            from harness import Case
            import sql

        # Keep the real fixture routing and replace its external commands.
        sinks = {'storage': 'file', 'pulsar': 'pulsar', 'kafka': 'kafka', 'mysql': 'mysql'}
        for name in ('charset_gbk', 'vector'):
            for sink, scheme in sinks.items():
                with (self.subTest(name=name, sink=sink), tempfile.TemporaryDirectory() as tmp,
                      patch.dict(os.environ, OUT_DIR=tmp), patch.object(sys, 'argv', ['run.py', sink]),
                      patch.object(Case, 'call', return_value='123') as command,
                      patch.object(sql, 'connect'), patch.object(sql, 'rows', return_value=[['Release Version: v8.5.0']]),
                      patch.object(time, 'sleep'), contextlib.redirect_stdout(io.StringIO())):
                    runpy.run_path(str(self.utils.parent / name / 'run.py'), run_name='__main__')
                    commands = [v.args for v in command.call_args_list]
                    feed, = [args for args in commands if args[0] == 'cdc_cli_changefeed']
                    self.assertIn('--start-ts=123', feed)
                    uri, = [v.removeprefix('--sink-uri=') for v in feed if v.startswith('--sink-uri=')]
                    self.assertTrue(uri.startswith(f'{scheme}://'))
                    consumers = [a for a in commands if a[0].endswith('_consumer')]
                    if sink == 'mysql':
                        self.assertFalse(consumers)
                    else:
                        consumer, = consumers
                        self.assertEqual(consumer[0], f'run_{sink}_consumer')
                        self.assertIn(uri.split('?')[0], [str(v).split('?')[0] for v in consumer])

    def test_missing_checkpoint_waits_but_other_read_failures_propagate(self):
        with patch.object(sys, 'path', [str(self.utils / 'workloads'), *sys.path]):
            import storage_consumer as consumer

        class NoSuchKey(Exception):
            pass

        storage = consumer.Bucket.__new__(consumer.Bucket)
        storage.bucket, storage.prefix = 'bucket', 'feed/'
        storage.client = MagicMock()
        storage.client.exceptions.NoSuchKey = NoSuchKey
        storage.client.get_object.side_effect = [NoSuchKey(), PermissionError()]
        stop = MagicMock()
        stop.is_set.side_effect = [False, False, True]
        with patch.object(consumer, 'Apply'), self.assertRaises(PermissionError):
            consumer.replay(storage, None, {}, {}, None, stop, 1)
        stop.wait.assert_called_once_with(1)
        storage.client.get_paginator.assert_not_called()
        storage.client.get_object.assert_called_with(Bucket='bucket', Key='feed/metadata')

    def test_consumer_errors_fail_even_when_the_table_diff_would_pass(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            config = root / 'compare.toml'
            config.write_text('[task]\noutput-dir="diff"\n')
            inspector = root / 'sync_diff_inspector'
            inspector.write_text('#!/bin/sh\nexit 0\n')
            inspector.chmod(0o755)
            env = dict(os.environ, PATH=tmp + os.pathsep + os.environ['PATH'], PYTHONDONTWRITEBYTECODE='1')
            failures = {
                'cdc_storage_consumer_stdout.log': 'Traceback (most recent call last):\nKeyError: data',
                'cdc_pulsar_consumer_stdout_2.log': 'cdc_pulsar_consumer: error: invalid sink',
            }
            for name, error in failures.items():
                with self.subTest(name=name):
                    log = root / name
                    for tool, args in [('check_sync_diff', [config, '1']), ('check_logs', [])]:
                        for failed in (False, True):
                            log.write_text('starting\n' + (error if failed else ''))
                            result = subprocess.run([self.utils / tool, root, *args], env=env, capture_output=True, text=True)
                            self.assertEqual(result.returncode, int(failed), result.stderr)
                            if failed:
                                self.assertIn(f'{log.name}:2', result.stderr)
                    log.unlink()

            # A consumer may fail while the inspector is already running.
            inspector.write_text('#!/bin/sh\necho "Traceback (most recent call last):" >>cdc_kafka_consumer_stdout.log\n')
            result = subprocess.run([self.utils / 'check_sync_diff', root, config, '1'],
                                    env=env, capture_output=True, text=True)
            self.assertEqual(result.returncode, 1, result.stderr)
            self.assertIn('cdc_kafka_consumer_stdout.log:1', result.stderr)


class PythonWorkloadTest(unittest.TestCase):
    def test_mixed_workload_checks_each_capture_including_restarts(self):
        root = SCRIPTS.parent / 'tests/integration_tests/_utils/workloads'
        with patch.object(sys, 'path', [str(root), *sys.path]):
            from mixed_dml import check_capture_logs
        with tempfile.TemporaryDirectory() as tmp, contextlib.redirect_stdout(io.StringIO()):
            case = MagicMock(work=Path(tmp))
            original = case.work / 'cdc0.log'
            original.write_text('INFO ticdc_rs::server::node: server closed\n')
            restarted = case.work / 'cdc1-restart-3.log'
            restarted.write_text('INFO ticdc_rs::messaging: Inject Drop Remote Message\n')
            with self.assertRaisesRegex(AssertionError, 'missing capture logs: cdc1.log'):
                check_capture_logs(case, (0, 1))
            second = case.work / 'cdc1.log'
            second.touch()
            with self.assertRaisesRegex(AssertionError, 'missing capture logs: cdc1.log'):
                check_capture_logs(case, (0, 1))
            second.write_text('timestamp DEBUG ticdc_rs::sql_transport: Args: (1, ERROR ticdc_rs: message)\n')
            check_capture_logs(case, (0, 1))
            case.call.assert_called_with('check_logs', case.work)
            for path in (original, restarted):
                with self.subTest(path=path.name):
                    before = path.read_bytes()
                    with path.open('a') as log:
                        log.write('timestamp ERROR ticdc_rs: capture ownership lost or persistence was fenced\n')
                    with self.assertRaisesRegex(AssertionError, f'{path.name}:2'):
                        check_capture_logs(case, (0, 1))
                    path.write_bytes(before)

    def worker_case(self):
        root = SCRIPTS.parent / 'tests/integration_tests/_utils/workloads'
        with patch.object(sys, 'path', [str(root), *sys.path]):
            from harness import Case
        case = Case.__new__(Case)
        case.workers = []
        case.children = []
        case.cleanup = lambda: None
        return case

    def test_cleanup_reports_failed_workers_without_masking_a_primary_failure(self):
        case = self.worker_case()
        case.background(sys.exit, 1).join()
        with self.assertRaisesRegex(RuntimeError, 'fixture worker .* exited with 1'):
            case.__exit__(None, None, None)
        case.__exit__(ValueError, ValueError('primary'), None)

    def test_continuous_workers_must_not_exit_even_with_zero_status(self):
        for status in (0, 1):
            with self.subTest(status=status):
                case = self.worker_case()
                with self.assertRaisesRegex(RuntimeError, f'exit.*exited early with status {status}'):
                    case.run_workers_for(5, (time.sleep, 30), (sys.exit, status))
                self.assertEqual([w.exitcode for w in case.workers], [-signal.SIGKILL, status])

    def test_early_kill_is_not_mistaken_for_scheduled_shutdown(self):
        parent = os.getpid()

        def stop_early():
            if os.getpid() != parent:
                os.kill(os.getpid(), signal.SIGKILL)

        case = self.worker_case()
        with self.assertRaisesRegex(RuntimeError, f'stop_early.*exited early with status {-signal.SIGKILL}'):
            case.run_workers_for(5, (stop_early,), (time.sleep, 30))
        self.assertEqual([w.exitcode for w in case.workers], [-signal.SIGKILL, -signal.SIGKILL])

    def test_continuous_workers_are_reaped_at_the_deadline(self):
        case = self.worker_case()
        with contextlib.redirect_stdout(io.StringIO()):
            case.run_workers_for(0.1, (time.sleep, 30), (time.sleep, 30))
        self.assertEqual([w.exitcode for w in case.workers], [-signal.SIGKILL, -signal.SIGKILL])

    def test_redo_probe_waits_for_files_and_requires_progress_beyond_the_checkpoint(self):
        root = SCRIPTS.parent / 'tests/integration_tests/_utils/workloads'
        probe = runpy.run_path(str(root / 'fixture_checks.py'))['redo_resolved_ts']
        with tempfile.TemporaryDirectory() as tmp, patch.object(subprocess, 'check_output') as meta, \
                contextlib.redirect_stdout(io.StringIO()):
            storage = Path(tmp) / 'redo data'
            args = ('feed', '100', storage.as_uri(), tmp)
            self.assertEqual(probe(*args), 1)
            archive = storage / 'feed'
            archive.mkdir(parents=True)
            self.assertEqual(probe(*args), 1)
            meta.assert_not_called()
            (archive / 'archive.sqlite').touch()
            meta.side_effect = ['resolved-ts:100', 'resolved-ts:101', subprocess.CalledProcessError(1, 'cdc'),
                                'resolved-ts:101']
            self.assertEqual(probe(*args), 1)
            self.assertEqual(probe(*args), 0)
            with self.assertRaises(subprocess.CalledProcessError):
                probe(*args)
            self.assertEqual(probe('feed', '100', 's3://bucket/redo', tmp), 0)

    def test_resume_boundary_uses_the_gc_worker_not_a_changefeed_lease(self):
        root = SCRIPTS.parent / 'tests/integration_tests'
        with patch.object(sys, 'path', [str(root / '_utils/workloads'), *sys.path]):
            read = runpy.run_path(str(root / 'changefeed_resume_with_checkpoint_ts/run.py'))['transaction_safe_point']
        case = MagicMock()
        lease = {'service_id': 'ticdc-default', 'safe_point': 900}
        worker = {'service_id': 'gc_worker', 'safe_point': 500}
        case.call.return_value = json.dumps({'service_gc_safe_points': [lease, worker]})
        self.assertEqual(read(case, 'http://pd'), 500)
        case.call.assert_called_once()
        separate = json.dumps({'service_gc_safe_points': [lease], 'gc_safe_point': 0})
        case.call.side_effect = [separate, '500', separate, '', separate, '0']
        self.assertEqual(read(case, 'http://pd'), 500)
        self.assertIn('/tidb/store/gcworker/saved_safe_point', case.call.call_args.args)
        for _ in range(2):
            with self.assertRaisesRegex(AssertionError, 'missing transaction GC safe point'):
                read(case, 'http://pd')

    def test_ddl_wait_requires_one_synced_modify_even_if_all_data_matches(self):
        with patch.object(sys, 'path', [str(SCRIPTS), *sys.path]):
            evidence = runpy.run_path(str(SCRIPTS / 'integration-test.py'))['ddl_wait_evidence']
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            work = root / 'ddl_wait'
            work.mkdir()
            (work / 'loader-counts.json.log').write_text(json.dumps({'passed': True}))
            (work / 'cdc.log').write_text('DDL replicate success feed=demo source_ts=42\n')
            log = root / 'runner.log'
            result = 'verified a single synced downstream MODIFY COLUMN job: 134\n'
            for count in (0, 1, 2):
                log.write_text('check diff successfully\n' * 3 + result * count)
                self.assertEqual(evidence('ddl_wait', root, log)['passed'], count == 1)

    def test_mysql_failures_survive_the_logging_pipeline(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / 'input.sql').write_text('USE missing_database;')
            mysql = root / 'mysql'
            mysql.write_text('#!/bin/bash\n[[ $* == *tidb_enable_clustered_index* ]] && exit 0\n'
                             'echo "-------ERROR 1049 (42000) at line 1" >&2\nexit 1\n')
            mysql.chmod(0o755)
            env = dict(os.environ, PATH=f"{root}:{os.environ['PATH']}", TEST_NAME="multi_tables_ddl", OUT_DIR=tmp)
            with patch.object(sys, 'path', [str(SCRIPTS), *sys.path]):
                evidence = runpy.run_path(str(SCRIPTS / 'integration-test.py'))['sql_execution_evidence']
            for i, (helper, sql) in enumerate([('run_sql_file', root / 'input.sql'),
                                               ('run_sql', 'USE missing_database;')], 1):
                tool = SCRIPTS.parent / 'tests/integration_tests/_utils' / helper
                result = subprocess.run([tool, sql, 'localhost', '4000'], env=env)
                self.assertEqual(result.returncode, 1)
                report = evidence(env['TEST_NAME'], root)
                self.assertFalse(report['passed'])
                self.assertEqual(len(report['errors']), i)
                self.assertIn('ERROR 1049', report['errors'][-1]['message'])

    def test_mixed_workload_inserts_new_keys_and_updates_existing_rows(self):
        root = SCRIPTS.parent / "tests/integration_tests/_utils/workloads"
        with patch.object(sys, 'path', [str(root), *sys.path]):
            workload = runpy.run_path(str(root / "ycsb.py"))
        execute = workload["execute"]
        db = MagicMock()
        cursor = db.__enter__.return_value.cursor.return_value.__enter__.return_value
        rng = MagicMock()
        rng.random.side_effect = [0.9, 0.1]
        rng.randrange.return_value = 0
        rng.choice.return_value = "`FIELD0`"
        rng.randbytes.return_value = b"x"
        settings = {"recordcount": "1", "operationcount": "2", "mysql.db": "fixture", "fieldcount": "1",
                    "updateproportion": "0.5", "insertproportion": "0.5", "target": "100"}
        with patch.dict(execute.__globals__, connect=lambda *args: db), patch("random.Random", return_value=rng), \
                patch("time.sleep") as sleep, contextlib.redirect_stdout(io.StringIO()):
            execute("run", settings)
        insert, update = cursor.execute.call_args_list
        self.assertEqual(insert.args[1][0], workload["key"](1))
        self.assertEqual(update.args[1][-1], workload["key"](0))
        self.assertEqual(sleep.call_count, 2)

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
