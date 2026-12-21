from pathlib import Path
import time

from harness import Case


def main():
    with Case(__file__) as case:
        captured_logs = ""
        # Helper function to log raw content before validation

        def log_raw_content(description, content):

            print(f"  [RAW] {description}:", flush=True)
            case.pipeline([(("echo", content), {}), (("sed", "s/^/    /"), {})])
            print("", flush=True)

        # Helper function to wait for log content with timeout

        def wait_for_log_content(*args):
            log_file = args[0]
            pattern = args[1]
            description = args[2]
            max_wait = (args[3] if len(args) >= 4 else "") or "30"
            print(f"  Waiting for {description} (max {max_wait}s)...", flush=True)
            for i in range(1, int(max_wait) + 1):
                if case.pipeline([(("grep", "-q", pattern, log_file), {"stderr": "/dev/null"})], check=False) == 0:
                    print(f"  Found after {i}s", flush=True)
                    return 0
                time.sleep(1)
            print(f"  Not found after {max_wait}s", flush=True)
            return 1

        # Helper function to require log pattern (STRICT validation - fails if not found)
        # If $captured_logs is set, validates against that instead of re-grepping the file

        def require_log_pattern(*args):
            log_file = args[0]
            pattern = args[1]
            description = args[2]
            context = (args[3] if len(args) >= 4 else "") or ""
            # Use captured_logs if available, otherwise grep the file
            search_content = ""
            if bool((captured_logs or "")):
                search_content = captured_logs
            else:
                search_content = case.pipeline(
                    [(("cat", log_file), {"stderr": "/dev/null"})], capture=True, check=False
                )
            if (
                case.pipeline(
                    [(("echo", search_content), {}), (("grep", "-q", pattern), {"stderr": "/dev/null"})], check=False
                )
                == 0
            ):
                print(f"    ✓ VALIDATED: {description}", flush=True)
                return 0
            else:
                print(f"    ✗ FAILED: {description} - pattern not found: {pattern}", flush=True)
                if bool(context):
                    print(f"    Context: {context}", flush=True)
                print("    Debug: searching log content...", flush=True)
                case.pipeline(
                    [
                        (("echo", search_content), {}),
                        (("grep", "-E", "(Row:|DMLEvent|WriteEvents)"), {"stderr": "/dev/null"}),
                        (("head", "-5"), {}),
                        (("sed", "s/^/    /"), {}),
                    ],
                    check=False,
                )
                raise SystemExit(1)

        # Helper function to require log pattern is NOT present (negative validation)
        # If $captured_logs is set, validates against that instead of re-grepping the file

        def require_no_log_pattern(log_file, pattern, description):

            # Use captured_logs if available, otherwise grep the file
            search_content = ""
            if bool((captured_logs or "")):
                search_content = captured_logs
            else:
                search_content = case.pipeline(
                    [(("cat", log_file), {"stderr": "/dev/null"})], capture=True, check=False
                )
            if (
                case.pipeline(
                    [(("echo", search_content), {}), (("grep", "-q", pattern), {"stderr": "/dev/null"})], check=False
                )
                == 0
            ):
                print(f"    ✗ FAILED: {description} - sensitive data leaked!", flush=True)
                case.pipeline(
                    [
                        (("echo", search_content), {}),
                        (("grep", pattern), {"stderr": "/dev/null"}),
                        (("head", "-3"), {}),
                        (("sed", "s/^/    /"), {}),
                    ]
                )
                raise SystemExit(1)
            else:
                print(f"    ✓ VALIDATED: {description}", flush=True)
                return 0

        def run():
            nonlocal captured_logs
            case.reset_workdir()
            case.call("start_tidb_cluster", "--workdir", case.work)
            case.cwd = Path(case.work).resolve(strict=True)
            # Create test database on both upstream and downstream
            case.sql("CREATE DATABASE IF NOT EXISTS log_redaction_test;")
            case.sql("CREATE DATABASE IF NOT EXISTS log_redaction_test;", "DOWN")
            # ==========================================================================
            # Test 1: Redaction OFF mode with BlackHole sink
            # This test uses blackhole sink to FORCE DMLEvent logging code path
            # ==========================================================================
            print("=== Test 1: Redaction OFF mode (BlackHole sink - forces DMLEvent logging) ===", flush=True)
            case.server("--redact-info-log", "off", "--logsuffix", "_off_blackhole")
            # Create blackhole changefeed to force DMLEvent.String() logging
            blackhole_sink_uri = "blackhole://"
            case.call(
                "cdc_cli_changefeed",
                "create",
                f"--sink-uri={blackhole_sink_uri}",
                "--changefeed-id=blackhole-off-test",
                f"--config={case.directory}/conf/changefeed.toml",
            )
            case.sql_file("data/test.sql")
            # Wait for blackhole sink to process events (it logs at Debug level)
            print("  Waiting for BlackHole sink to process events...", flush=True)
            wait_for_log_content(
                f"{case.work}/cdc_off_blackhole.log", "BlackHoleSink: WriteEvents", "DMLEvent logs", "30"
            )
            print("  [Validation] OFF mode with BlackHole sink:", flush=True)
            print("", flush=True)
            # Capture BlackHole logs once for all validations
            captured_logs = case.pipeline(
                [
                    (
                        ("grep", "BlackHoleSink: WriteEvents", f"{case.work}/cdc_off_blackhole.log"),
                        {"stderr": "/dev/null"},
                    )
                ],
                capture=True,
                check=False,
            )
            log_raw_content("BlackHole DMLEvent logs (OFF mode)", captured_logs)
            # STRICT POSITIVE VALIDATION: DMLEvent with raw data MUST be present
            print("  [1/2] Verifying DMLEvent logs contain raw sensitive data:", flush=True)
            require_log_pattern(
                f"{case.work}/cdc_off_blackhole.log",
                "BlackHoleSink: WriteEvents.*Row:.*Password1!",
                "DMLEvent shows plain text row data (Password1! visible)",
                "BlackHole sink should log DMLEvent with raw row values in OFF mode",
            )
            # Also verify Row format is present (ensures safeRowToString was called)
            print("  [2/2] Verifying Row format in DMLEvent output:", flush=True)
            require_log_pattern(
                f"{case.work}/cdc_off_blackhole.log",
                "Row:.*,",
                "Row data format is present in logs",
                "safeRowToString() should format row data with comma separators",
            )
            # Clear captured_logs after use
            captured_logs = ""
            print(f"[{time.strftime('%c')}] ✓ OFF mode (BlackHole): Raw data visible in DMLEvent logs", flush=True)
            case.call("cleanup_process", case.binary)
            # ==========================================================================
            # Test 2: Redaction MARKER mode with BlackHole sink
            # ==========================================================================
            print("", flush=True)
            print("=== Test 2: Redaction MARKER mode (BlackHole sink) ===", flush=True)
            case.sql("DROP DATABASE IF EXISTS log_redaction_test;")
            case.sql("DROP DATABASE IF EXISTS log_redaction_test;", "DOWN")
            case.sql("CREATE DATABASE log_redaction_test;")
            case.sql("CREATE DATABASE log_redaction_test;", "DOWN")
            case.server("--redact-info-log", "marker", "--logsuffix", "_marker_blackhole")
            case.call(
                "cdc_cli_changefeed",
                "create",
                f"--sink-uri={blackhole_sink_uri}",
                "--changefeed-id=blackhole-marker-test",
                f"--config={case.directory}/conf/changefeed.toml",
            )
            case.sql_file("data/test.sql")
            print("  Waiting for BlackHole sink to process events...", flush=True)
            wait_for_log_content(
                f"{case.work}/cdc_marker_blackhole.log", "BlackHoleSink: WriteEvents", "DMLEvent logs", "30"
            )
            print("  [Validation] MARKER mode with BlackHole sink:", flush=True)
            print("", flush=True)
            # Capture BlackHole logs once for all validations
            captured_logs = case.pipeline(
                [
                    (
                        ("grep", "BlackHoleSink: WriteEvents", f"{case.work}/cdc_marker_blackhole.log"),
                        {"stderr": "/dev/null"},
                    )
                ],
                capture=True,
                check=False,
            )
            log_raw_content("BlackHole DMLEvent logs (MARKER mode)", captured_logs)
            # STRICT POSITIVE VALIDATION: DMLEvent MUST have markers wrapping data
            print("  [1/3] Verifying DMLEvent logs have ‹› markers:", flush=True)
            require_log_pattern(
                f"{case.work}/cdc_marker_blackhole.log",
                "BlackHoleSink: WriteEvents.*Row:.*‹",
                "DMLEvent row data wrapped with ‹› markers",
                "MARKER mode should wrap sensitive data with ‹› markers",
            )
            print("  [2/3] Verifying sensitive data is wrapped (not raw):", flush=True)
            # Check that Password1! appears ONLY inside markers (using captured_logs)
            if (
                case.pipeline([(("echo", captured_logs), {}), (("grep", "-q", "Password1!"), {})], check=False) == 0
            ) and (
                case.pipeline([(("echo", captured_logs), {}), (("grep", "-q", "‹.*Password1!.*›"), {})], check=False)
                == 0
            ):
                print("    ✓ VALIDATED: Password1! is wrapped in ‹› markers", flush=True)
            else:
                # Check if raw Password1! appears without markers (this is a failure)
                if (
                    case.pipeline(
                        [(("echo", captured_logs), {}), (("grep", "-v", "‹"), {}), (("grep", "-q", "Password1!"), {})],
                        check=False,
                    )
                    == 0
                ):
                    print("    ✗ FAILED: Password1! appears without ‹› markers", flush=True)
                    raise SystemExit(1)
                print("    ✓ VALIDATED: Sensitive data properly handled in MARKER mode", flush=True)
            print("  [3/3] Verifying closing marker is present:", flush=True)
            require_log_pattern(
                f"{case.work}/cdc_marker_blackhole.log",
                "›",
                "Closing marker › is present",
                "MARKER mode must have both opening ‹ and closing › markers",
            )
            # Clear captured_logs after use
            captured_logs = ""
            print(f"[{time.strftime('%c')}] ✓ MARKER mode (BlackHole): Data wrapped with ‹› markers", flush=True)
            case.call("cleanup_process", case.binary)
            # ==========================================================================
            # Test 3: Redaction ON mode with BlackHole sink
            # ==========================================================================
            print("", flush=True)
            print("=== Test 3: Redaction ON mode (BlackHole sink) ===", flush=True)
            case.sql("DROP DATABASE IF EXISTS log_redaction_test;")
            case.sql("DROP DATABASE IF EXISTS log_redaction_test;", "DOWN")
            case.sql("CREATE DATABASE log_redaction_test;")
            case.sql("CREATE DATABASE log_redaction_test;", "DOWN")
            case.server("--redact-info-log", "on", "--logsuffix", "_on_blackhole")
            case.call(
                "cdc_cli_changefeed",
                "create",
                f"--sink-uri={blackhole_sink_uri}",
                "--changefeed-id=blackhole-on-test",
                f"--config={case.directory}/conf/changefeed.toml",
            )
            case.sql_file("data/test.sql")
            print("  Waiting for BlackHole sink to process events...", flush=True)
            wait_for_log_content(
                f"{case.work}/cdc_on_blackhole.log", "BlackHoleSink: WriteEvents", "DMLEvent logs", "30"
            )
            print("  [Validation] ON mode with BlackHole sink:", flush=True)
            print("", flush=True)
            # Capture BlackHole logs once for all validations
            captured_logs = case.pipeline(
                [
                    (
                        ("grep", "BlackHoleSink: WriteEvents", f"{case.work}/cdc_on_blackhole.log"),
                        {"stderr": "/dev/null"},
                    )
                ],
                capture=True,
                check=False,
            )
            log_raw_content("BlackHole DMLEvent logs (ON mode)", captured_logs)
            # STRICT POSITIVE VALIDATION: DMLEvent MUST show redacted format (?)
            print("  [1/3] Verifying DMLEvent logs show redacted '?' placeholder:", flush=True)
            require_log_pattern(
                f"{case.work}/cdc_on_blackhole.log",
                "BlackHoleSink: WriteEvents.*Row:.*\\?",
                "DMLEvent row data shows '?' redaction placeholder",
                "ON mode should replace all sensitive data with '?'",
            )
            # STRICT NEGATIVE VALIDATION: No sensitive data should leak
            print("  [2/3] Verifying NO sensitive data leaks in logs:", flush=True)
            sensitive_patterns = ["Password1!", "SecretPass1!", "SecretPass2!", "4532-1000-1000", "4532-2000-2000"]
            for pattern in (*sensitive_patterns,):
                require_no_log_pattern(
                    f"{case.work}/cdc_on_blackhole.log", pattern, f"No leak of sensitive value: {pattern}"
                )
            print("  [3/3] Verifying Row format shows only '?' (no actual values):", flush=True)
            # Extract Row content from captured_logs and verify it's just "?"
            row_content = case.pipeline(
                [(("echo", captured_logs), {}), (("grep", "-o", "Row: [^;]*"), {}), (("head", "-1"), {})],
                capture=True,
                check=False,
            )
            if bool(row_content):
                log_raw_content("Row content in ON mode", row_content)
                if case.pipeline([(("echo", row_content), {}), (("grep", "-q", "Row: \\?"), {})], check=False) == 0:
                    print("    ✓ VALIDATED: Row shows only '?' placeholder", flush=True)
                else:
                    print(f"    ✗ FAILED: Row should show only '?' but got: {row_content}", flush=True)
                    raise SystemExit(1)
            else:
                print("    ✗ FAILED: No Row content found in logs", flush=True)
                raise SystemExit(1)
            # Clear captured_logs after use
            captured_logs = ""
            print(
                f"[{time.strftime('%c')}] ✓ ON mode (BlackHole): All sensitive data fully redacted to '?'", flush=True
            )
            case.call("cleanup_process", case.binary)
            # ==========================================================================
            # Test 4: MySQL sink validation (original test with strict validation)
            # ==========================================================================
            if case.sink == "mysql":
                print("", flush=True)
                print("=== Test 4: MySQL sink redaction validation ===", flush=True)
                case.sql("DROP DATABASE IF EXISTS log_redaction_test;")
                case.sql("DROP DATABASE IF EXISTS log_redaction_test;", "DOWN")
                case.sql("CREATE DATABASE log_redaction_test;")
                case.sql("CREATE DATABASE log_redaction_test;", "DOWN")

                def run_mysql_workload():
                    # Capture logs only after the sink has applied all test rows.
                    case.sql_file("data/test.sql")
                    case.downstream_table("log_redaction_test.users")
                    case.compare("conf/diff_config.toml")

                # Test OFF mode with MySQL sink
                print("  [4a] OFF mode with MySQL sink:", flush=True)
                case.server("--redact-info-log", "off", "--logsuffix", "_off_mysql")
                sink_uri = "mysql://normal:123456@127.0.0.1:3306/"
                case.call(
                    "cdc_cli_changefeed",
                    "create",
                    f"--sink-uri={sink_uri}",
                    f"--config={case.directory}/conf/changefeed.toml",
                )
                run_mysql_workload()
                # Capture MySQL logs once for all validations
                captured_logs = case.pipeline(
                    [(("grep", "-E", "(Query:|Args:)", f"{case.work}/cdc_off_mysql.log"), {"stderr": "/dev/null"})],
                    capture=True,
                    check=False,
                )
                log_raw_content("MySQL Query/Args logs (OFF mode)", captured_logs)
                # STRICT: Query and Args must show raw data
                require_log_pattern(
                    f"{case.work}/cdc_off_mysql.log", "Query:.*Password1!", "MySQL Query shows plain text values"
                )
                require_log_pattern(
                    f"{case.work}/cdc_off_mysql.log", "Args:.*Password1!", "MySQL Args shows plain text values"
                )
                captured_logs = ""
                case.call("cleanup_process", case.binary)
                # Test MARKER mode with MySQL sink
                print("", flush=True)
                print("  [4b] MARKER mode with MySQL sink:", flush=True)
                case.sql("DROP DATABASE IF EXISTS log_redaction_test;")
                case.sql("DROP DATABASE IF EXISTS log_redaction_test;", "DOWN")
                case.sql("CREATE DATABASE log_redaction_test;")
                case.sql("CREATE DATABASE log_redaction_test;", "DOWN")
                case.server("--redact-info-log", "marker", "--logsuffix", "_marker_mysql")
                case.call(
                    "cdc_cli_changefeed",
                    "create",
                    f"--sink-uri={sink_uri}",
                    f"--config={case.directory}/conf/changefeed.toml",
                )
                run_mysql_workload()
                # Capture MySQL logs once for all validations
                captured_logs = case.pipeline(
                    [(("grep", "-E", "(Query:|Args:)", f"{case.work}/cdc_marker_mysql.log"), {"stderr": "/dev/null"})],
                    capture=True,
                    check=False,
                )
                log_raw_content("MySQL Query/Args logs (MARKER mode)", captured_logs)
                # STRICT: Query and Args must have markers
                require_log_pattern(
                    f"{case.work}/cdc_marker_mysql.log", "Query:.*‹", "MySQL Query wrapped with ‹› markers"
                )
                require_log_pattern(
                    f"{case.work}/cdc_marker_mysql.log",
                    "Args:.*‹.*Password1!.*›",
                    "MySQL Args values wrapped with ‹› markers",
                )
                captured_logs = ""
                case.call("cleanup_process", case.binary)
                # Test ON mode with MySQL sink
                print("", flush=True)
                print("  [4c] ON mode with MySQL sink:", flush=True)
                case.sql("DROP DATABASE IF EXISTS log_redaction_test;")
                case.sql("DROP DATABASE IF EXISTS log_redaction_test;", "DOWN")
                case.sql("CREATE DATABASE log_redaction_test;")
                case.sql("CREATE DATABASE log_redaction_test;", "DOWN")
                case.server("--redact-info-log", "on", "--logsuffix", "_on_mysql")
                case.call(
                    "cdc_cli_changefeed",
                    "create",
                    f"--sink-uri={sink_uri}",
                    f"--config={case.directory}/conf/changefeed.toml",
                )
                run_mysql_workload()
                # Capture MySQL logs once for all validations
                captured_logs = case.pipeline(
                    [(("grep", "-E", "(Query:|Args:)", f"{case.work}/cdc_on_mysql.log"), {"stderr": "/dev/null"})],
                    capture=True,
                    check=False,
                )
                log_raw_content("MySQL Query/Args logs (ON mode)", captured_logs)
                # STRICT: Query and Args must show '?' placeholder
                require_log_pattern(f"{case.work}/cdc_on_mysql.log", "Query: \\?", "MySQL Query redacted to '?'")
                require_log_pattern(
                    f"{case.work}/cdc_on_mysql.log", "Args:.*\\?", "MySQL Args redacted to '?' placeholders"
                )
                # STRICT: No sensitive data should leak
                require_no_log_pattern(
                    f"{case.work}/cdc_on_mysql.log", "Password1!", "No sensitive data leaked in MySQL sink ON mode"
                )
                captured_logs = ""
                case.call("cleanup_process", case.binary)
                print(f"[{time.strftime('%c')}] ✓ MySQL sink: All redaction modes validated", flush=True)
            # ==========================================================================
            # Test 5: API mode switching
            # ==========================================================================
            print("", flush=True)
            print("=== Test 5: API mode switching ===", flush=True)
            case.server("--redact-info-log", "off", "--logsuffix", "_api", "--addr", "127.0.0.1:8300")
            # OFF -> MARKER transition
            print("  Testing OFF -> MARKER transition:", flush=True)
            response = case.call(
                "curl",
                "-s",
                "-w",
                "\\n%{http_code}",
                "-X",
                "POST",
                "--user",
                "ticdc:ticdc_secret",
                "-H",
                "Content-Type: application/json",
                "-d",
                '{"redact_info_log": "marker"}',
                "http://127.0.0.1:8300/api/v2/log/redact",
                capture=True,
            )
            http_code = case.pipeline([(("echo", response), {}), (("tail", "-n1"), {})], capture=True)
            response_body = case.pipeline([(("echo", response), {}), (("sed", "$d"), {})], capture=True)
            if http_code == "200":
                print("    ✓ VALIDATED: OFF -> MARKER transition succeeded", flush=True)
            else:
                print(f"    ✗ FAILED: OFF -> MARKER transition failed (HTTP {http_code})", flush=True)
                log_raw_content("API Response", response_body)
                raise SystemExit(1)
            # MARKER -> ON transition
            print("  Testing MARKER -> ON transition:", flush=True)
            response = case.call(
                "curl",
                "-s",
                "-w",
                "\\n%{http_code}",
                "-X",
                "POST",
                "--user",
                "ticdc:ticdc_secret",
                "-H",
                "Content-Type: application/json",
                "-d",
                '{"redact_info_log": "on"}',
                "http://127.0.0.1:8300/api/v2/log/redact",
                capture=True,
            )
            http_code = case.pipeline([(("echo", response), {}), (("tail", "-n1"), {})], capture=True)
            if http_code == "200":
                print("    ✓ VALIDATED: MARKER -> ON transition succeeded", flush=True)
            else:
                print(f"    ✗ FAILED: MARKER -> ON transition failed (HTTP {http_code})", flush=True)
                raise SystemExit(1)
            # ON -> OFF transition (should FAIL - security restriction)
            print("  Testing ON -> OFF transition (should be rejected):", flush=True)
            response = case.call(
                "curl",
                "-s",
                "-w",
                "\\n%{http_code}",
                "-X",
                "POST",
                "--user",
                "ticdc:ticdc_secret",
                "-H",
                "Content-Type: application/json",
                "-d",
                '{"redact_info_log": "off"}',
                "http://127.0.0.1:8300/api/v2/log/redact",
                capture=True,
            )
            http_code = case.pipeline([(("echo", response), {}), (("tail", "-n1"), {})], capture=True)
            if http_code == "400":
                print("    ✓ VALIDATED: ON -> OFF transition correctly rejected (security feature)", flush=True)
            else:
                print(f"    ✗ FAILED: ON -> OFF should be rejected but got HTTP {http_code}", flush=True)
                raise SystemExit(1)
            case.call("cleanup_process", case.binary)
            # ==========================================================================
            # Test 6: API error handling for invalid modes
            # ==========================================================================
            print("", flush=True)
            print("=== Test 6: API error handling for invalid modes ===", flush=True)
            case.server("--redact-info-log", "off", "--logsuffix", "_api_error", "--addr", "127.0.0.1:8300")
            # Test "maker" typo (common mistake for "marker")
            print("  Testing 'maker' typo (should return error):", flush=True)
            response = case.call(
                "curl",
                "-s",
                "-w",
                "\\n%{http_code}",
                "-X",
                "POST",
                "--user",
                "ticdc:ticdc_secret",
                "-H",
                "Content-Type: application/json",
                "-d",
                '{"redact_info_log": "maker"}',
                "http://127.0.0.1:8300/api/v2/log/redact",
                capture=True,
            )
            http_code = case.pipeline([(("echo", response), {}), (("tail", "-n1"), {})], capture=True)
            response_body = case.pipeline([(("echo", response), {}), (("sed", "$d"), {})], capture=True)
            if http_code == "400":
                print("    ✓ HTTP 400 returned for 'maker' typo", flush=True)
                if (
                    case.pipeline(
                        [(("echo", response_body), {}), (("grep", "-q", "invalid redact mode"), {})], check=False
                    )
                    == 0
                ):
                    print("    ✓ VALIDATED: Error message contains 'invalid redact mode'", flush=True)
                else:
                    print("    ✗ FAILED: Error message should contain 'invalid redact mode'", flush=True)
                    raise SystemExit(1)
            else:
                print(f"    ✗ FAILED: Expected HTTP 400 but got {http_code}", flush=True)
                raise SystemExit(1)
            # Test another invalid mode
            print("  Testing 'invalid_mode' (should return error):", flush=True)
            response = case.call(
                "curl",
                "-s",
                "-w",
                "\\n%{http_code}",
                "-X",
                "POST",
                "--user",
                "ticdc:ticdc_secret",
                "-H",
                "Content-Type: application/json",
                "-d",
                '{"redact_info_log": "invalid_mode"}',
                "http://127.0.0.1:8300/api/v2/log/redact",
                capture=True,
            )
            http_code = case.pipeline([(("echo", response), {}), (("tail", "-n1"), {})], capture=True)
            if http_code == "400":
                print("    ✓ VALIDATED: HTTP 400 returned for 'invalid_mode'", flush=True)
            else:
                print(f"    ✗ FAILED: Expected HTTP 400 but got {http_code}", flush=True)
                raise SystemExit(1)
            print(f"[{time.strftime('%c')}] ✓ API error handling: Invalid modes return proper errors", flush=True)
            case.call("cleanup_process", case.binary)
            print("", flush=True)
            print("==========================================", flush=True)
            print("All log redaction tests passed!", flush=True)
            print("==========================================", flush=True)

        case.cleanup = lambda: case.call("stop_tidb_cluster")
        run()
        case.success()


if __name__ == "__main__":
    main()
