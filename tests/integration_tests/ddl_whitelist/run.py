import sys

from harness import Case


def main():
    with Case(__file__) as case:
        case.call("start_tidb_cluster", "--workdir", case.work,
                  "--tidb-config", case.directory / "conf/tidb_config.toml")
        case.server()
        timestamp = case.timestamp()
        sink_uri = f"mysql://root@{case.env['DOWN_TIDB_HOST']}:{case.env['DOWN_TIDB_PORT']}/"
        for mode in ("default", "forced", "ignored"):
            config = case.work / f"{mode}.toml"
            force = "true" if mode == "forced" else "false"
            config.write_text(f'force-replicate = {force}\n[filter]\nrules = ["ddl_whitelist_{mode}*.*"]\n')
            case.call("cdc_cli_changefeed", "create", "-c", f"ddl-whitelist-{mode}",
                      f"--start-ts={timestamp}", f"--sink-uri={sink_uri}", f"--config={config}")
        case.call(sys.executable, "-B", case.directory / "test.py")
        case.finish()


if __name__ == "__main__":
    main()
