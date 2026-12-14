#!/usr/bin/env python3
"""Generate large insert, update and delete transactions for the CDC test."""

import argparse

from sql import connect


def transact(db, operation, batch, rows):
    db.begin()
    try:
        with db.cursor() as cursor:
            if operation == "insert":
                for _ in range(rows):
                    cursor.execute("INSERT INTO large_txn_table (batch_id, data) VALUES (%s, %s)",
                                   (batch, "a" * 1024))
            elif operation == "update":
                cursor.execute("UPDATE large_txn_table SET data=%s WHERE batch_id=%s", ("b" * 1024, batch))
            else:
                cursor.execute("DELETE FROM large_txn_table WHERE batch_id=%s", (batch,))
        db.commit()
    except BaseException:
        db.rollback()
        raise
    suffix = f", {rows} rows" if operation == "insert" else ""
    print(f"Committed large {operation} transaction (batch {batch}{suffix})", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", required=True)
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--database", required=True)
    parser.add_argument("--rows", type=int, default=1000)
    parser.add_argument("--txns", type=int, default=10)
    args = parser.parse_args()
    if args.rows <= 0 or args.txns <= 0:
        parser.error("rows and transaction counts must be positive")
    with connect(args.host, args.port, args.database) as db:
        with db.cursor() as cursor:
            cursor.execute("""CREATE TABLE IF NOT EXISTS large_txn_table (
                id INT AUTO_INCREMENT PRIMARY KEY, batch_id INT, data LONGTEXT)""")
        for operation in ("insert", "update", "delete"):
            for batch in range(args.txns):
                transact(db, operation, batch, args.rows)
        with db.cursor() as cursor:
            cursor.execute("TRUNCATE TABLE large_txn_table")
        for batch in range(args.txns):
            transact(db, "insert", batch, args.rows)


if __name__ == "__main__":
    main()
