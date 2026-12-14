import random
import time

from harness import Case


def main():
    with Case(__file__) as case:
        start_ts = ""
        stdout_file = f"{case.work}/stdout.log"
        cdc_launched = ""

        def prepare_tidb_cluster():
            nonlocal start_ts
            case.reset_workdir()
            case.call("start_tidb_cluster", "--workdir", case.work)
            # record tso before we create tables to skip the system table DDLs
            start_ts = case.timestamp()
            case.sql("CREATE table test.simple1(id int primary key, val int);")

        def try_to_run_cdc(*args):
            nonlocal cdc_launched
            if args[0] == "valid":
                print("try a VALID cdc server command", flush=True)
                case.server()
            else:
                print("try an INVALID cdc server command", flush=True)
                case.call(
                    "run_cdc_server",
                    "--supposed-to-fail",
                    "true",
                    "--workdir",
                    case.work,
                    "--binary",
                    case.binary,
                    "--pd",
                    "None",
                )
            # Wait the failed cdc to quit
            time.sleep(20)
            print(
                f"{args[0]} ~~~ running cdc ",
                str(case.pipeline([(("ps", "-a"), {}), (("grep", "cdc"), {})], capture=True)),
                flush=True,
            )
            if case.pipeline([(("ps", "-a"), {}), (("grep", "cdc.test"), {})], capture=True) == "":
                cdc_launched = "false"
                print("Failed to start cdc, the usage tips should be printed", flush=True)
                return 0
            cdc_launched = "true"
            print("Succeed to run cdc, now create a changefeed, no usage tips should be printed", flush=True)
            print(f"pid{case.pipeline([(('ps', '-a'), {}), (('grep', 'cdc.test'), {})], capture=True)}", flush=True)
            topic_name = f"ticdc-server-tips-test-{random.randrange(32768)}"
            match str(case.sink):
                case "kafka":
                    sink_uri = f"kafka+ssl://127.0.0.1:9092/{topic_name}?protocol=open-protocol&partition-num=4&kafka-client-id=cdc_server_tips&kafka-version={case.env['KAFKA_VERSION']}&max-message-bytes=10485760"
                case "storage":
                    sink_uri = (
                        f"file://{case.work}/storage_test/{topic_name}?protocol=canal-json&enable-tidb-extension=true"
                    )
                case "pulsar":
                    case.call("run_pulsar_cluster", case.work, "normal")
                    sink_uri = f"pulsar://127.0.0.1:6650/{topic_name}?protocol=canal-json&enable-tidb-extension=true"
                case _:
                    sink_uri = "mysql+ssl://normal:123456@127.0.0.1:3306/"
            case.call("cdc_cli_changefeed", "create", f"--start-ts={start_ts}", f"--sink-uri={sink_uri}")
            match str(case.sink):
                case "kafka":
                    case.call(
                        "run_kafka_consumer",
                        case.work,
                        f"kafka://127.0.0.1:9092/{topic_name}?protocol=open-protocol&partition-num=4&version={case.env['KAFKA_VERSION']}&max-message-bytes=10485760",
                    )
                case "storage":
                    case.call("run_storage_consumer", case.work, sink_uri, "", "")
                case "pulsar":
                    case.call("run_pulsar_consumer", "--upstream-uri", sink_uri)
            print("Succeed to create a changefeed, no usage tips should be printed", flush=True)

        def stop_cdc():
            print("Later, cdc will receive a signal(SIGINT) and exit", flush=True)
            cdc_pid = case.call("get_cdc_pid", case.env["CDC_HOST"], case.env["CDC_PORT"], capture=True)
            print(f"cdc pid is {cdc_pid}", flush=True)
            time.sleep(60)
            case.call("kill_cdc_pid", cdc_pid)
            time.sleep(30)

        prepare_tidb_cluster()
        # If cdc gets started normally, no usage tips should be printed when exit
        try_to_run_cdc("valid")
        if cdc_launched == "true":
            # If the cdc was launched, send a signal to stop it and check stdout
            stop_cdc()
            case.call("check_usage_tips", stdout_file, "true")
        print(f" 1st test case {case.name} success! ", flush=True)
        # invalid command and should print usage tips
        try_to_run_cdc("invalid")
        if cdc_launched == "false":
            case.call("check_usage_tips", stdout_file, "false")
        else:
            print("CDC should not get started with invalid argument", flush=True)
            raise SystemExit(1)
        print(f" 2nd test case {case.name} success! ", flush=True)
        print(f"[{time.strftime('%c')}] <<<<<< run all test cases {case.name} success! >>>>>> ", flush=True)
        case.success()


if __name__ == "__main__":
    main()
