#!/usr/bin/env python3
"""List and run the repository's focused regression scenarios."""

import argparse
import os
from pathlib import Path
import runpy
import sys


def main():
    directory = Path(__file__).resolve().parent
    scripts = {}
    for path in sorted(directory.glob("*/*")):
        if path.is_file() and path.suffix in {".py", ".sh"}:
            if path.name in scripts:
                raise RuntimeError(f"Duplicate scenario name: {path.name}")
            scripts[path.name] = path

    parser = argparse.ArgumentParser(description=__doc__)
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument("--list", action="store_true", help="list scenarios by directory")
    action.add_argument("script", nargs="?", metavar="SCRIPT", help="scenario file name")
    parser.add_argument("args", nargs=argparse.REMAINDER, help="arguments passed to the scenario")
    options = parser.parse_args()

    if options.list:
        for path in scripts.values():
            if path.parent.name != "support":
                print(path.relative_to(directory))
        return

    script = scripts.get(options.script)
    if script is None:
        parser.error(f"unknown scenario {options.script!r}. Run with --list to see names.")

    os.chdir(directory.parents[1])
    if script.suffix == ".sh":
        os.execvp("bash", ["bash", str(script), *options.args])

    sys.path[:0] = [str(script.parent), str(directory / "support")]
    sys.argv = [str(script), *options.args]
    runpy.run_path(str(script), run_name="__main__")


if __name__ == "__main__":
    main()
