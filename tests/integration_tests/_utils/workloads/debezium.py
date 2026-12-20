#!/usr/bin/env python3
"""Compare CDC records with a live Debezium MySQL connector."""

import argparse
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import json
from pathlib import Path
import time
import uuid

import sqlparse
from sqlparse import tokens

from kafka_client import available, consumer
from sql import connect, identifier


LENGTHS = {"INTEGER": 11, "INTEGER UNSIGNED": 10, "INT": 11, "INT UNSIGNED": 10,
           "TINYINT": 4, "TINYINT UNSIGNED": 3, "BIGINT": 20, "BIT": 1, "CHAR": 1}
ALIASES = {"INTEGER": ("INT", None), "INTEGER UNSIGNED": ("INT UNSIGNED", None),
           "NUMERIC": ("DECIMAL", 3), "REAL": ("FLOAT", 6)}
DML = {"DELETE", "INSERT", "REPLACE", "UPDATE"}
DDL = {("CREATE", "DATABASE"), ("DROP", "DATABASE"), ("CREATE", "TABLE"),
       ("ALTER", "TABLE"), ("DROP", "TABLE")}


def sql_tokens(statement):
    parts = (item for parsed in sqlparse.parse(statement) for item in parsed.flatten())
    return [item for item in parts if not item.is_whitespace and item.ttype not in tokens.Comment
            and item.value != ";"]


def normalize(statement):
    normalized = []
    for token in sql_tokens(statement):
        value = token.value
        if value.startswith("`") and value.endswith("`"):
            value = value[1:-1].replace("``", "`")
        elif token.ttype in tokens.Keyword:
            value = value.upper()
            value = ALIASES.get(value, (value, None))[0]
        normalized.append(value)
    return normalized


def generates_record(statement):
    words = [part.value.upper() for part in sql_tokens(statement)[:4]]
    if not words:
        return False
    # sqlparse sometimes combines compound keywords into one token.
    words = ' '.join(words).split()
    return words[0] in DML or tuple(words[:2]) in DDL


def canonical_record(message, reference):
    if not message.value():
        return None
    key = json.loads(message.key())
    value = json.loads(message.value())
    payload = value["payload"]
    if not reference and (payload.get("op") == "m" or "op" not in payload and message.partition() != 0):
        return None
    payload.pop("source", None)
    payload.pop("ts_ms", None)
    if "ddl" in payload:
        payload["ddl"] = normalize(payload["ddl"])
    if reference and payload.get("tableChanges"):
        table = payload["tableChanges"][0].get("table")
        if table is not None:
            for column in table["columns"]:
                kind = column["typeName"]
                if kind in LENGTHS and column["length"] == LENGTHS[kind]:
                    column["length"] = None
                if kind in ALIASES:
                    name, jdbc = ALIASES[kind]
                    column["typeName"] = name
                    column["typeExpression"] = column["typeExpression"].replace(kind, name, 1)
                    if jdbc is not None:
                        column["jdbcType"] = jdbc
    return key, value


class Reader:
    def __init__(self, broker, topic, reference):
        self.consumer = consumer(topic, broker, uuid.uuid4().hex, "latest")
        self.reference = reference
        self.queue = deque()

    def ready(self):
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            if self.consumer.assignment():
                return
            self.queue.extend(available(self.consumer.consume(num_messages=16, timeout=0.5)))
        raise TimeoutError("the fixture could not subscribe to its Kafka topic")

    def fetch(self):
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            while self.queue:
                message = self.queue.popleft()
                result = canonical_record(message, self.reference)
                if result is not None:
                    return result
            self.queue.extend(available(self.consumer.consume(num_messages=16, timeout=0.25)))
        return None


def execute(connection, statement):
    with connection.cursor() as cursor:
        cursor.execute(statement)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dir", type=Path, default=Path("sql"))
    parser.add_argument("--broker", default="127.0.0.1:9092")
    parser.add_argument("--database", default="test")
    parser.add_argument("--mysql-port", type=int, default=3310)
    parser.add_argument("--tidb-port", type=int, default=4000)
    parser.add_argument("--debezium-topic", default="output_debezium")
    parser.add_argument("--ticdc-topic", default="output_ticdc")
    args = parser.parse_args()
    schema = identifier(args.database)
    paths = sorted(path for path in args.dir.rglob("*") if path.suffix in {".sql", ".ddl"})
    if not paths:
        parser.error(f"no fixtures found in {args.dir}")
    passed = failed = emitted = 0
    with ExitStack() as stack, ThreadPoolExecutor(max_workers=2) as executor:
        readers = [Reader(args.broker, args.debezium_topic, True), Reader(args.broker, args.ticdc_topic, False)]
        for reader in readers:
            stack.callback(reader.consumer.close)
        list(executor.map(Reader.ready, readers))
        for path in paths:
            print(f"Run case={path}", flush=True)
            with connect("127.0.0.1", args.mysql_port) as mysql, connect("127.0.0.1", args.tidb_port) as tidb:
                def query(statement):
                    list(executor.map(execute, (mysql, tidb), (statement, statement)))
                    return list(executor.map(Reader.fetch, readers))

                for statement in (f"DROP DATABASE IF EXISTS {schema}", f"CREATE DATABASE {schema}"):
                    query(statement)
                # USE changes session state and emits no CDC record.
                for connection in (mysql, tidb):
                    execute(connection, f"USE {schema}")
                for statement in sqlparse.split(path.read_text()):
                    if not sql_tokens(statement):
                        continue
                    reference, actual = query(statement)
                    if generates_record(statement) and actual != reference:
                        print(f"CDC mismatch for {statement}\nreference={reference!r}\nactual={actual!r}", flush=True)
                        failed += 1
                    else:
                        emitted += int(actual is not None and generates_record(statement))
                        passed += 1
    if failed or not emitted:
        raise SystemExit(f"Test finished with error failed={failed} passed={passed} emitted={emitted}")
    print(f"All tests pass failed=0 passed={passed} emitted={emitted}", flush=True)


if __name__ == "__main__":
    main()
