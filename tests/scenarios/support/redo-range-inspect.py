#!/usr/bin/env python3
"""Count validated records per redo segment and optionally export their frames."""

import argparse
import json
from pathlib import Path

from redo_wire import segment


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    parser.add_argument("output", type=Path, nargs="?")
    args = parser.parse_args()
    if args.output:
        args.output.mkdir(mode=0o700, parents=True, exist_ok=True)
    count = {path.name: sum(1 for _ in segment(path, args.output / path.name if args.output else None))
             for path in sorted(args.archive.glob("*.log"))}
    if not count:
        raise ValueError("no redo log segments")
    print(json.dumps(count, sort_keys=True))


if __name__ == "__main__":
    main()
