"""Start a fixture cluster interactively for debugging."""

from harness import Case


def main():
    with Case(__file__) as case:
        case.call("stop_tidb_cluster")
        case.start_open_replication("ticdc-default-value-test", "mysql://normal:123456@127.0.0.1:3306/")
        input("Enter to exit...")
        case.finish()


if __name__ == "__main__":
    main()
