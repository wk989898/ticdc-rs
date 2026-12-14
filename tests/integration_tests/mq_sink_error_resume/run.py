import random

from harness import Case


def main():
    with Case(__file__) as case:
        max_retries = "20"

        if case.sink != "pulsar":
            case.skip("unsupported configuration")
        case.reset_workdir()
        case.call("start_tidb_cluster", "--workdir", case.work)
        pd_addr = f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}"
        topic_name = f"ticdc-mq-sink-error-resume-test-{random.randrange(32768)}"
        case.call("run_pulsar_cluster", case.work, "normal")
        sink_uri = f"pulsar://127.0.0.1:6650/{topic_name}?protocol=canal-json&enable-tidb-extension=true"
        # Return one failpoint error to fail the changefeed.
        # Note we return one error for the failpoint, if owner retry changefeed frequently, it may break the test.
        case.env["TICDC_RS_FAILPOINTS"] = (
            "ticdc-rs/pulsar/PulsarSinkAsyncSendError=1*return(true)"
        )
        case.server("--addr", "127.0.0.1:8300", "--pd", pd_addr)
        changefeed_id = case.pipeline(
            [
                (("cdc_cli_changefeed", "create", f"--pd={pd_addr}", f"--sink-uri={sink_uri}"), {}),
                (("grep", "^ID:"), {}),
                (("head", "-n1"), {}),
                (("awk", "{print $2}"), {}),
            ],
            capture=True,
        )
        case.call("run_pulsar_consumer", "--upstream-uri", sink_uri)
        case.sql("CREATE DATABASE mq_sink_error_resume;")
        case.sql("CREATE table mq_sink_error_resume.t1(id int primary key auto_increment, val int);")
        case.sql("CREATE table mq_sink_error_resume.t2(id int primary key auto_increment, val int);")
        case.spawn(("run_sql", "INSERT INTO mq_sink_error_resume.t1 VALUES ();"), {})
        case.wait_for(
            int(max_retries),
            lambda: case.call(
                "check_changefeed_status",
                "127.0.0.1:8300",
                changefeed_id,
                "warning",
                "last_warning",
                f"{case.sink} sink injected error",
                check=False,
            )
            == 0,
        )
        case.wait_for(
            int(max_retries),
            lambda: case.call("check_changefeed_status", "127.0.0.1:8300", changefeed_id, "normal", check=False)
            == 0,
        )
        case.downstream_table("mq_sink_error_resume.t1")
        case.downstream_table("mq_sink_error_resume.t2")
        case.compare("conf/diff_config.toml")
        case.sql("INSERT INTO mq_sink_error_resume.t1 VALUES (),();")
        case.sql("INSERT INTO mq_sink_error_resume.t2 VALUES (),();")
        case.sql("UPDATE mq_sink_error_resume.t2 SET val = 100;")
        case.compare("conf/diff_config.toml")
        case.env["TICDC_RS_FAILPOINTS"] = ""
        case.call("cleanup_process", case.binary)
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
