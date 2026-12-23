#!/usr/bin/env python3
"""Run integration fixtures serially in local Docker."""

import argparse
import json
from pathlib import Path
import subprocess
import sys


SUITE = Path(__file__).resolve().parent
REPO = SUITE.parents[1]
RUNNER = REPO / "scripts/integration-test.py"
SINKS = ("mysql", "kafka", "pulsar", "storage")


def cases(sink, runner_args):
    profile = "nextgen" if "--nextgen" in runner_args else "classic"
    return json.loads((SUITE / f"{profile}-profiles.json").read_text()).get(sink, [])


def run_cases(sink, selected, runner_args=()):
    if not selected:
        raise ValueError(f"No integration cases selected for the {sink} sink")
    available = set(cases(sink, runner_args))
    unsupported = set(selected) - available
    if unsupported:
        raise ValueError(f"unsupported integration cases for {sink}: {sorted(unsupported)}")
    command = [sys.executable, "-B", str(RUNNER), "--sink", sink, "--compact"]
    for name in selected:
        command.extend(("--case", name))
    subprocess.run([*command, *runner_args], cwd=REPO, check=True)


def split_runner_args():
    args = sys.argv[1:]
    if "--" not in args:
        return args, []
    delimiter = args.index("--")
    return args[:delimiter], args[delimiter + 1:]


def main():
    parser = argparse.ArgumentParser(description=__doc__, epilog="Pass runtime options after --.")
    parser.add_argument("sink", choices=SINKS, nargs="?", default="mysql")
    parser.add_argument("cases", nargs="?", help="case names separated by spaces, or *")
    parser.add_argument("start_at", nargs="?", help="resume the ordered case list from this name")
    parser.add_argument("--debug", action="store_true", help="keep a private Classic fixture cluster open")
    parser.add_argument("--list", action="store_true", help="list the available local cases for this sink")
    args, runner_args = split_runner_args()
    options = parser.parse_args(args)
    selected = [name for name in cases(options.sink, runner_args) if name != "dummy"]
    if options.list:
        print("\n".join(selected))
        return
    if options.debug:
        if options.sink != "mysql" or "--nextgen" in runner_args:
            parser.error("--debug requires the Classic mysql sink")
        selected = ["dummy"]
        runner_args = ["--interactive", *runner_args]
    elif options.start_at:
        if options.start_at not in selected:
            parser.error(f"unknown start case: {options.start_at}")
        selected = selected[selected.index(options.start_at):]
    elif options.cases and options.cases != "*":
        selected = options.cases.split()
    run_cases(options.sink, selected, runner_args)


if __name__ == "__main__":
    main()
