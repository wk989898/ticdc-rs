#!/usr/bin/env python3
"""Generate the wide Kafka workload without holding the SQL file in memory."""

import argparse
from pathlib import Path

from sql import identifier


MAX_COLUMN = 16383


def generate(output, database, table, row_bytes, count):
    database, table = identifier(database), identifier(table)
    columns = row_bytes // MAX_COLUMN
    output.write(f"DROP DATABASE IF EXISTS {database};\nCREATE DATABASE {database};\nUSE {database};\n")
    definition = ''.join(f", a{index} VARCHAR({MAX_COLUMN})" for index in range(columns))
    output.write(f"CREATE TABLE {table}(id int primary key{definition});\n")
    field = ", '" + "a" * MAX_COLUMN + "'"
    for index in range(count):
        output.write(f"INSERT INTO {table} VALUES ({index}")
        for _ in range(columns):
            output.write(field)
        output.write(");\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--row-bytes", type=int, default=1024 * 1024)
    parser.add_argument("--row-count", type=int, default=1)
    parser.add_argument("--sql-file-path", type=Path, default=Path("test.sql"))
    parser.add_argument("--database-name", default="kafka_big_messages")
    parser.add_argument("--table-name", default="test")
    args = parser.parse_args()
    if args.row_bytes <= 0 or args.row_count <= 0:
        parser.error("row bytes and row count must be positive")
    with args.sql_file_path.open("w") as output:
        generate(output, args.database_name, args.table_name, args.row_bytes, args.row_count)


if __name__ == "__main__":
    main()
