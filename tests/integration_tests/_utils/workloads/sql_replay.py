"""Apply typed Rust CDC decoder events to the fixture SQL endpoint."""

import json
import re
import struct

from sql import quoted, rows


def json_value(kind, data, depth=0):
    if depth >= 100:
        raise ValueError("TiDB JSON has more than 100 levels")
    if kind in (1, 3):
        count, size = struct.unpack_from("<II", data)
        data = data[:size]
        values = 8 + (6 * count if kind == 1 else 0)
        header = values + 5 * count
        if header > len(data):
            raise ValueError("invalid TiDB JSON object or array header")
        entries = []
        for index in range(count):
            position = values + 5 * index
            entry_kind, offset = struct.unpack_from("<BI", data, position)
            if entry_kind == 4:
                entry = data[position + 1:position + 2]
            else:
                if not header <= offset < len(data):
                    raise ValueError("invalid TiDB JSON value offset")
                entry = data[offset:]
            entries.append(json_value(entry_kind, entry, depth + 1))
        if kind == 3:
            return entries
        keys = []
        for index in range(count):
            offset, length = struct.unpack_from("<IH", data, 8 + 6 * index)
            if not header <= offset <= offset + length <= len(data):
                raise ValueError("invalid TiDB JSON key offset")
            keys.append(data[offset:offset + length].decode())
        return dict(zip(keys, entries, strict=True))
    if kind == 4 and data[0] < 3:
        return (None, True, False)[data[0]]
    if kind in (9, 10, 11):
        return struct.unpack_from({9: "<q", 10: "<Q", 11: "<d"}[kind], data)[0]
    if kind == 12:
        size = 0
        for index, byte in enumerate(data[:10]):
            size |= (byte & 127) << (7 * index)
            if byte < 128 and size <= len(data) - index - 1:
                return data[index + 1:index + 1 + size].decode()
        raise ValueError("invalid TiDB JSON string length")
    if kind in (14, 15, 16):
        value, = struct.unpack_from("<Q", data)
        date = f"{value >> 50:04}-{(value >> 46) & 15:02}-{(value >> 41) & 31:02}"
        clock = f"{(value >> 36) & 31:02}:{(value >> 30) & 63:02}:{(value >> 24) & 63:02}"
        return date if kind == 14 else f"{date} {clock}.{(value >> 4) & 0xfffff:06}"
    if kind == 17:
        nanos, = struct.unpack_from("<q", data)
        return duration(nanos // 1000)
    raise ValueError(f"unsupported TiDB JSON type {kind}")


def duration(micros):
    seconds, micro = divmod(abs(micros), 1_000_000)
    minute, second = divmod(seconds, 60)
    hour, minute = divmod(minute, 60)
    return f"{'-' if micros < 0 else ''}{hour:02}:{minute:02}:{second:02}.{micro:06}"


def scalar(column, textual=False):
    value = column["value"]
    kind = value["kind"]
    data = value.get("value")
    if kind == "bytes":
        raw = bytes(data)
        return raw.decode("utf-8") if textual else raw
    if kind == "json":
        binary = bytes(data)
        return json.dumps(json_value(binary[0], binary[1:]), allow_nan=False, ensure_ascii=False)
    if kind == "vector":
        vector = bytes(data)
        size, = struct.unpack_from("<I", vector)
        return json.dumps(struct.unpack_from(f"<{size}f", vector, 4))
    if kind == "duration_micros":
        return duration(data)
    if kind == "date_time":
        date = f"{data['year']:04}-{data['month']:02}-{data['day']:02}"
        if column["mysql_type"] == 10:
            return date
        return f"{date} {data['hour']:02}:{data['minute']:02}:{data['second']:02}.{data['micro']:06}"
    return data


class Apply:
    def __init__(self, db, reconstruct=None):
        self.db = db
        self.reconstruct = reconstruct
        self.columns = {}
        rows(self.db, "SET SESSION foreign_key_checks=0")
        if rows(self.db, "SHOW SESSION VARIABLES LIKE 'allow_auto_random_explicit_insert'"):
            rows(self.db, "SET SESSION allow_auto_random_explicit_insert=1")
        if rows(self.db, "SHOW SESSION VARIABLES LIKE 'tidb_placement_mode'"):
            rows(self.db, "SET SESSION tidb_placement_mode='ignore'")
        # Match ticdc-rs's downstream conversion rules, including projected rows and zero dates.
        disabled = {"NO_ZERO_IN_DATE", "NO_ZERO_DATE", "ERROR_FOR_DIVISION_BY_ZERO",
                    "NO_AUTO_CREATE_USER", "STRICT_TRANS_TABLES", "STRICT_ALL_TABLES"}
        enabled = {"IGNORE_SPACE", "NO_AUTO_VALUE_ON_ZERO", "ALLOW_INVALID_DATES"}
        mode, = rows(self.db, "SELECT @@session.sql_mode")[0]
        compatible = (set(filter(None, mode.split(","))) - disabled) | enabled
        rows(self.db, "SET SESSION sql_mode=%s", (",".join(sorted(compatible)),))

    def write(self, event, *, raw_csv=False):
        schema, table = event.get("schema", ""), event.get("table", "")
        if event["type"] == "ddl":
            self.ddl(schema, event["query"])
            return
        name = quoted(schema) + "." + quoted(table)
        if name not in self.columns:
            self.columns[name] = {
                column: (bool(generated), bool(charset), data_type == "bit")
                for column, generated, charset, data_type in rows(
                    self.db,
                    "SELECT COLUMN_NAME,GENERATION_EXPRESSION,CHARACTER_SET_NAME,DATA_TYPE "
                    "FROM information_schema.columns WHERE TABLE_SCHEMA=%s AND TABLE_NAME=%s",
                    (schema, table),
                )
            }
        metadata = self.columns[name]
        incoming = event.get("columns") or []
        if event.get("partial") and event["kind"] != "delete" and self.reconstruct is not None:
            incoming = self.reconstruct(event, lambda column: metadata[column][1])
        columns = [column for column in incoming if not metadata[column["name"]][0]]
        before = [column for column in event.get("before") or [] if not metadata[column["name"]][0]]

        def values(fields):
            return tuple(scalar(column, metadata[column["name"]][1]) for column in fields)

        kind = event["kind"]
        with self.db.cursor() as cursor:
            if kind in ("update", "delete"):
                previous = before or columns
                handles = [column for column in previous if column["handle_key"]]
                predicate = handles or previous
                if not predicate:
                    raise AssertionError(f"missing row identity for {name} {kind}")
                where = " AND ".join(f"{quoted(column['name'])} <=> %s" for column in predicate)
                criteria = values(predicate)
                if kind == "delete":
                    cursor.execute(f"DELETE FROM {name} WHERE {where} LIMIT 1", criteria)
                    return
                assignments = ",".join(f"{quoted(column['name'])}=%s" for column in columns)
                if assignments:
                    affected = cursor.execute(f"UPDATE {name} SET {assignments} WHERE {where} LIMIT 1",
                                              (*values(columns), *criteria))
                    if affected or not handles or cursor.execute(f"SELECT 1 FROM {name} WHERE {where} LIMIT 1", criteria):
                        return
            fields = ",".join(quoted(column["name"]) for column in columns)
            placeholders = ",".join(["%s"] * len(columns))
            if raw_csv and any(column["handle_key"] for column in columns):
                # The CSV decoder emits new values as inserts. REPLACE lets two
                # rows exchange unique keys even when no old values were emitted.
                cursor.execute(f"REPLACE INTO {name} ({fields}) VALUES ({placeholders})", values(columns))
                return
            assignments = []
            bit_columns = []
            for column in columns:
                column_name = quoted(column["name"])
                if metadata[column["name"]][2]:
                    # TiDB may reverse BIT bytes when evaluating VALUES(bit_column) in an upsert.
                    assignments.append(f"{column_name}=%s")
                    bit_columns.append(column)
                else:
                    assignments.append(f"{column_name}=VALUES({column_name})")
            query = f"INSERT INTO {name} ({fields}) VALUES ({placeholders})"
            if assignments:
                query += " ON DUPLICATE KEY UPDATE " + ",".join(assignments)
            cursor.execute(query, (*values(columns), *values(bit_columns)))

    @staticmethod
    def create_database(cursor, query):
        from pymysql.err import OperationalError, ProgrammingError

        # Disjoint feeds can create the same database concurrently. TiDB may
        # report a schema change before it can report the duplicate. Retry
        # this CREATE once and require success or an existing database.
        for attempt in range(2):
            try:
                cursor.execute(query)
            except OperationalError as error:
                if attempt or error.args[0] != 8028:
                    raise
                continue
            except ProgrammingError as error:
                if error.args[0] != 1007:
                    raise
            return

    def ddl(self, schema, query):
        if not query:
            return
        lead = re.sub(r"^\s*(?:/\*.*?\*/\s*)*", "", query, flags=re.DOTALL)
        database = re.match(r"(CREATE|DROP|ALTER|FLASHBACK)\s+(?:DATABASE|SCHEMA)\b", lead, flags=re.I)
        with self.db.cursor() as cursor:
            if schema and not database:
                self.create_database(cursor, f"CREATE DATABASE IF NOT EXISTS {quoted(schema)}")
                self.db.select_db(schema)
            if database and database[1].upper() == "CREATE":
                self.create_database(cursor, query)
            else:
                cursor.execute(query)
        self.columns.clear()
