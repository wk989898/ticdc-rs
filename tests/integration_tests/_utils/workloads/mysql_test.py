"""Execute the pinned TiDB mysql-test fixtures and compare their golden output."""

from concurrent.futures import ThreadPoolExecutor
from difflib import unified_diff
import re

import pymysql
import sqlparse

from sql import endpoint, identifier


RESULT_COMMANDS = ("explain", "select", "show", "execute", "describe", "desc", "admin", "with")
# These directives occur in the TiDB source tests but did not emit or execute
# a statement in the pinned mysql-test driver. Their .result files rely on it.
NO_ACTION = {"enable_info", "disable_info", "enable_metadata", "disable_metadata", "enable_ps_protocol",
             "disable_ps_protocol", "enable_warnings", "disable_warnings", "disable_connect_log",
             "disable_result_log", "enable_result_log", "send", "reap", "source", "let", "eval"}


def commands(path):
    pending = []
    start = 0
    for line_number, line in enumerate(path.read_text().splitlines(), 1):
        line = line.strip()
        if not line:
            continue
        if line.startswith(("#", "--")):
            if pending:
                yield start, "\n".join(pending)
                pending.clear()
            if line.startswith("--"):
                yield line_number, line
            continue
        if not pending:
            start = line_number
        pending.append(line)
        if line.endswith(";"):
            yield start, "\n".join(pending)
            pending.clear()
    if pending:
        yield start, "\n".join(pending)


def connection(schema, user="root", password=""):
    host, port = endpoint("UP")
    # Keep the server's text rendering of SQL values, including zero dates,
    # fractional seconds, and fixed-scale decimals.
    conversions = {key: value for key, value in pymysql.converters.conversions.items() if not isinstance(key, int)}
    db = pymysql.connect(host=host, port=port, user=user, password=password, database=schema or None,
                         charset="utf8mb4", autocommit=True, read_timeout=90, conv=conversions)
    with db.cursor() as cursor:
        for parameter in ("time_zone='Asia/Shanghai'", "tidb_init_chunk_size=1", "tidb_max_chunk_size=32",
                          "tidb_hash_join_concurrency=1"):
            cursor.execute(f"SET SESSION {parameter}")
    return db


def printable(value):
    if value is None:
        return "NULL"
    if isinstance(value, bytes):
        return value.decode("utf-8", "surrogateescape")
    return value


def execute(db, statement, replacements):
    with db.cursor() as cursor:
        cursor.execute(statement)
        stripped = re.sub(r"^\s*/\*.*?\*/", "", statement, flags=re.DOTALL).lstrip().lower()
        if stripped.startswith(RESULT_COMMANDS):
            columns = tuple(field[0] for field in cursor.description or ())
            values = [tuple(replacements.get(index, printable(value)) for index, value in enumerate(row, 1))
                      for row in cursor.fetchall()]
            return ["\t".join(row) for row in [columns, *values]]
    return []


def execute_transaction(db, statement, replacements):
    # The fixture driver wraps each statement in a transaction. Beginning the
    # next transaction also clears diagnostics before SHOW WARNINGS.
    db.begin()
    try:
        result = execute(db, statement, replacements)
        db.commit()
    except pymysql.MySQLError:
        db.rollback()
        raise
    return result


def concurrent(schema, workers, statements, accepted):
    def run(group):
        with connection(schema) as db:
            for statement in group:
                try:
                    execute_transaction(db, statement, {})
                except pymysql.MySQLError as error:
                    if not any(value in str(error.args[1]) for value in accepted):
                        raise
    workers = min(workers, len(statements))
    with ThreadPoolExecutor(workers) as pool:
        list(pool.map(run, (statements[index::workers] for index in range(workers))))


def test(path, output):
    schema = path.stem
    db = connection("test")
    with db.cursor() as cursor:
        cursor.execute(f"CREATE DATABASE {identifier(schema)}")
    db.select_db(schema)
    sessions = {"default": db}
    current = "default"
    lines, queued = [], []
    errors = []
    replacements = {}
    sorted_result = False
    workers = 0
    count = 0
    try:
        for line, command in commands(path):
            text = command.removeprefix("--").strip()
            name, _, directive = text.partition(" ")
            if command.startswith("--") or name in {"connect", "connection", "disconnect", "let", "eval"}:
                if name == "echo":
                    lines.append(directive)
                elif name == "error":
                    errors = directive.split(",")
                elif name == "sorted_result":
                    sorted_result = True
                elif name == "replace_column":
                    fields = directive.split()
                    replacements = {int(index): value for index, value in zip(fields[::2], fields[1::2], strict=True)}
                elif name == "begin_concurrent":
                    workers = int(directive or 8)
                elif name == "end_concurrent":
                    concurrent(schema, workers, queued, errors)
                    workers, queued, errors = 0, [], []
                elif name == "connect":
                    current, _host, user, password, database = (field.strip() for field in directive.rstrip(";").strip("()").split(","))
                    sessions[current] = connection(database, user, password)
                elif name == "connection":
                    current = directive.rstrip(";")
                    if current not in sessions:
                        raise AssertionError(f"unknown mysql-test connection {current}")
                elif name == "disconnect":
                    sessions.pop(directive.rstrip(";")).close()
                    current = "default"
                elif name not in NO_ACTION:
                    raise ValueError(f"{path}:{line}: unsupported mysql-test directive {name}")
                continue
            count += 1
            if workers:
                queued.append(command)
                continue
            for statement in sqlparse.split(command):
                lines.append(statement)
                try:
                    result = execute_transaction(sessions[current], statement, replacements)
                except pymysql.MySQLError as error:
                    if not errors:
                        raise AssertionError(f"{path}:{line}: {statement}") from error
                    code, message = error.args
                    lines.append(f"Error {code}: {message}".replace("\r", ""))
                else:
                    # The fixture directive permits an error. The result file
                    # decides whether this specific statement must emit one.
                    if sorted_result:
                        # Keep the column header ahead of the sorted data rows.
                        result[1:] = sorted(result[1:])
                    lines.extend(result)
                errors, replacements, sorted_result = [], {}, False
    finally:
        for session in sessions.values():
            session.close()
    expected = path.parent.parent / "r" / path.with_suffix(".result").name
    actual = "\n".join(lines) + "\n"
    (output / expected.name).write_text(actual, errors="surrogateescape")
    baseline = expected.read_text()
    if actual != baseline:
        delta = "".join(unified_diff(baseline.splitlines(keepends=True), actual.splitlines(keepends=True),
                                     fromfile=str(expected), tofile=str(output / expected.name)))
        raise AssertionError(delta[:12000])
    print(f"{path.name}: ok! {count} test cases passed", flush=True)


def run(root, output):
    output.mkdir()
    fixtures = sorted(root.glob("t/*.test"))
    if not fixtures:
        raise ValueError(f"no mysql-test fixtures at {root}")
    for path in fixtures:
        test(path, output)
