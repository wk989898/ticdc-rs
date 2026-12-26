"""MySQL connections for workloads in the isolated integration test container."""

import os
import re


def identifier(name):
    if not re.fullmatch(r"[a-zA-Z_][a-zA-Z0-9_]*", name):
        raise ValueError(f"invalid fixture SQL identifier: {name!r}")
    return f"`{name}`"


def connect(host, port, database=None, user="root", password=""):
    import pymysql

    return pymysql.connect(host=host, port=int(port), user=user, password=password,
                           database=database, charset="utf8mb4", autocommit=True, binary_prefix=True,
                           connect_timeout=10, read_timeout=120, write_timeout=120)


def endpoint(side):
    return (os.environ.get(f"{side}_TIDB_HOST", "127.0.0.1"),
            int(os.environ.get(f"{side}_TIDB_PORT", 4000 if side == "UP" else 3306)))


def quoted(name):
    return "`" + name.replace("`", "``") + "`"


def rows(connection, query, args=None):
    with connection.cursor() as cursor:
        cursor.execute(query, args)
        return cursor.fetchall()


def cdc_tables(connection):
    query = "SELECT table_name FROM information_schema.tables WHERE table_schema='tidb_cdc'"
    return {name for (name,) in rows(connection, query)}
