import re
import subprocess

from harness import Case


case = Case(__file__)
if case.sink != "mysql":
    print(f"skip {case.name} for sink type {case.sink}")
elif case.env["NEXT_GEN"] != "1":
    print(f"skip {case.name} because NEXT_GEN is disabled")
else:
    with case:
        case.binary = "cdc"
        case.call("stop_tidb_cluster", check=False)
        case.call("start_tidb_cluster", "--workdir", case.work)
        case.server()
        command = ["cdc", "cli", "--server", "http://127.0.0.1:8300", "changefeed", "pause",
                   "--changefeed-id", "missing-keyspace"]
        result = subprocess.run(command, env=case.env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        if (result.returncode == 0 or "please specify --keyspace or -k" not in result.stdout
                or re.search(r"^Error:\s*$", result.stdout, re.MULTILINE)):
            raise AssertionError(f"unexpected missing-keyspace response: {result.stdout}")
        case.finish()
