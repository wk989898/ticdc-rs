"""Exercise nine transaction types with shared banking, inventory and social data."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from itertools import count
import json
from pathlib import Path
import random
import time

from sql import connect, endpoint


TYPES = ("create_order", "cancel_order", "bank_transfer", "bank_multi_transfer", "social_create_post",
         "social_interact", "inventory_adjust", "user_activity", "complex_mixed")
WEIGHTS = (25, 10, 22, 5, 15, 12, 5, 4, 2)
RETRYABLE = {1205, 1213, 8028, 9007}
DEBIT = """UPDATE accounts SET balance=balance-%s,total_out=total_out+%s,version=version+1,updated_at=%s
           WHERE account_id=%s AND balance>=%s"""
CREDIT = """UPDATE accounts SET balance=balance+%s,total_in=total_in+%s,version=version+1,updated_at=%s
            WHERE account_id=%s"""
HISTORY = """INSERT INTO transaction_history (from_account,to_account,amount,tx_type,created_at)
             VALUES (%s,%s,%s,1,%s)"""
RESTOCK = "UPDATE inventory SET stock=stock+%s,version=version+1,updated_at=%s WHERE product_id=%s"
POST_COUNT = "UPDATE users SET post_count=post_count+1,version=version+1 WHERE user_id=%s"


class Worker:
    def __init__(self, cursor, users, products, ids):
        self.sql = cursor.execute
        self.cursor = cursor
        self.users = range(1, users + 1)
        self.products = range(1, products + 1)
        self.ids = ids

    def create_order(self, now):
        user = random.choice(self.users)
        order = next(self.ids)
        size = random.randint(20, 50) if random.randrange(10) == 0 else random.randint(1, 10)
        items = [(random.choice(self.products), random.randint(1, 5), random.randint(1, 100) * 10) for _ in range(size)]
        total = sum(quantity * price for _, quantity, price in items)
        self.sql("""INSERT INTO orders (order_id,user_id,total_amount,item_count,status,created_at,updated_at)
                    VALUES (%s,%s,%s,%s,0,%s,%s)""", (order, user, total, size, now, now))
        for product, quantity, price in items:
            self.sql("""INSERT INTO order_items (order_id,product_id,quantity,price) VALUES (%s,%s,%s,%s)
                        ON DUPLICATE KEY UPDATE quantity=quantity+VALUES(quantity)""", (order, product, quantity, price))
            updated = self.sql("""UPDATE inventory SET stock=stock-%s,total_sold=total_sold+%s,
                                  version=version+1,updated_at=%s WHERE product_id=%s AND stock>=%s""",
                               (quantity, quantity, now, product, quantity))
            if updated == 0:
                return False
        self.sql(DEBIT, (total, total, now, user, total))
        return True

    def cancel_order(self, now):
        self.sql("SELECT order_id,user_id,total_amount FROM orders WHERE status=0 ORDER BY RAND() LIMIT 1")
        found = self.cursor.fetchone()
        if found is None:
            return False
        order, user, total = found
        self.sql("SELECT product_id,quantity FROM order_items WHERE order_id=%s", (order,))
        items = self.cursor.fetchall()
        self.sql("UPDATE orders SET status=1,updated_at=%s WHERE order_id=%s", (now, order))
        for product, quantity in items:
            self.sql("DELETE FROM order_items WHERE order_id=%s AND product_id=%s", (order, product))
            self.sql("""UPDATE inventory SET stock=stock+%s,total_sold=total_sold-%s,version=version+1,
                        updated_at=%s WHERE product_id=%s""", (quantity, quantity, now, product))
        self.sql(CREDIT, (total, total, now, user))
        return True

    def transfer(self, amount, now):
        sender, receiver = random.sample(self.users, 2)
        if not self.sql(DEBIT, (amount, amount, now, sender, amount)):
            return False
        self.sql(CREDIT, (amount, amount, now, receiver))
        self.sql(HISTORY, (sender, receiver, amount, now))
        return True

    def bank_transfer(self, now):
        return self.transfer(random.randint(1, 100) * 10, now)

    def bank_multi_transfer(self, now):
        for _ in range(random.randint(2, 6)):
            self.transfer(random.randint(1, 50) * 10, now)
        return True

    def social_create_post(self, now):
        user = random.choice(self.users)
        post = next(self.ids)
        self.sql("""INSERT INTO posts (post_id,user_id,content,like_count,comment_count,status,created_at)
                    VALUES (%s,%s,%s,0,0,0,%s)""", (post, user, f"Post content {post} from user {user}", now))
        tags = ("tech", "life", "food", "travel", "sports", "music", "art", "news")
        for _ in range(random.randint(1, 5)):
            self.sql("INSERT IGNORE INTO post_tags (post_id,tag) VALUES (%s,%s)", (post, random.choice(tags)))
        self.sql(POST_COUNT, (user,))
        return True

    def social_interact(self, now):
        user = random.choice(self.users)
        operation = random.randrange(3)
        if operation == 2:
            following = random.choice(self.users)
            if following == user:
                following = following % len(self.users) + 1
            self.sql("INSERT IGNORE INTO follows (follower_id,following_id,created_at) VALUES (%s,%s,%s)",
                     (user, following, now))
            self.sql("UPDATE users SET following_count=following_count+1 WHERE user_id=%s", (user,))
            self.sql("UPDATE users SET follower_count=follower_count+1 WHERE user_id=%s", (following,))
            return True
        self.sql("SELECT post_id,user_id FROM posts WHERE status=0 ORDER BY RAND() LIMIT 1")
        found = self.cursor.fetchone()
        if found is None:
            return False
        post, author = found
        if operation == 0:
            self.sql("INSERT IGNORE INTO likes (user_id,post_id,created_at) VALUES (%s,%s,%s)", (user, post, now))
            self.sql("UPDATE posts SET like_count=like_count+1 WHERE post_id=%s", (post,))
            self.sql("UPDATE users SET like_count=like_count+1 WHERE user_id=%s", (author,))
        else:
            self.sql("INSERT INTO comments (post_id,user_id,content,created_at) VALUES (%s,%s,%s,%s)",
                     (post, user, f"Comment from user {user}", now))
            self.sql("UPDATE posts SET comment_count=comment_count+1 WHERE post_id=%s", (post,))
        return True

    def inventory_adjust(self, now):
        for _ in range(random.randint(3, 10)):
            self.sql(RESTOCK, (random.randrange(50, 250), now, random.choice(self.products)))
        return True

    def user_activity(self, _now):
        user = random.choice(self.users)
        self.sql("""REPLACE INTO users (user_id,username,post_count,follower_count,following_count,like_count,version)
                    VALUES (%s,%s,
                        (SELECT COALESCE(post_count,0) FROM (SELECT post_count FROM users WHERE user_id=%s) t1),
                        (SELECT COALESCE(follower_count,0) FROM (SELECT follower_count FROM users WHERE user_id=%s) t2)+1,
                        (SELECT COALESCE(following_count,0) FROM (SELECT following_count FROM users WHERE user_id=%s) t3),
                        (SELECT COALESCE(like_count,0) FROM (SELECT like_count FROM users WHERE user_id=%s) t4),
                        (SELECT COALESCE(version,0) FROM (SELECT version FROM users WHERE user_id=%s) t5)+1)""",
                 (user, f"user_{user}", user, user, user, user, user))
        return True

    def complex_mixed(self, now):
        for _ in range(random.randint(50, 500)):
            operation = random.randrange(4)
            user = random.choice(self.users)
            if operation == 0:
                self.sql(RESTOCK, (random.randrange(-10, 10), now, random.choice(self.products)))
            elif operation == 1:
                delta = random.randrange(-100, 100) * 10
                if delta > 0:
                    self.sql("UPDATE accounts SET balance=balance+%s,total_in=total_in+%s,version=version+1 WHERE account_id=%s",
                             (delta, delta, user))
            elif operation == 2:
                self.sql(HISTORY, (user, random.choice(self.users), random.randint(1, 100), now))
            else:
                self.sql(POST_COUNT, (user,))
        return True


def connection():
    return connect(*endpoint("UP"), database="complex_txn")


def prepare(args):
    with connection() as db, db.cursor() as cursor:
        for statement in args.schema.read_text().split(';'):
            if statement.strip():
                cursor.execute(statement)
        now = int(time.time())
        for first in range(1, args.products + 1, 100):
            cursor.executemany("INSERT INTO inventory VALUES (%s,%s,1000,0,0,%s)",
                               [(key, f"Product_{key}", now) for key in range(first, min(first + 100, args.products + 1))])
        for first in range(1, args.users + 1, 100):
            keys = range(first, min(first + 100, args.users + 1))
            cursor.executemany("INSERT INTO accounts VALUES (%s,%s,10000,0,0,0,%s)", [(key, key, now) for key in keys])
            cursor.executemany("INSERT INTO users VALUES (%s,%s,0,0,0,0,0)", [(key, f"user_{key}") for key in keys])


def workload(args, number, ids, deadline):
    from pymysql import MySQLError

    assigned = args.total_txns // args.concurrency + (number < args.total_txns % args.concurrency)
    outcomes = Counter()
    sequence = 0
    with connection() as db, db.cursor() as cursor:
        worker = Worker(cursor, args.users, args.products, ids)
        for tx_index in range(assigned):
            if time.monotonic() >= deadline:
                raise TimeoutError(f"worker {number} completed {tx_index} of {assigned} transactions")
            while True:
                kind = random.choices(TYPES, WEIGHTS)[0]
                if time.monotonic() >= deadline:
                    raise TimeoutError(f"worker {number} ran out of time retrying transaction {tx_index}")
                for retry in range(3):
                    db.begin()
                    try:
                        now = int(time.time())
                        applied = getattr(worker, kind)(now)
                        if applied:
                            cursor.execute("INSERT INTO txn_sequence VALUES (%s,%s,%s,%s)",
                                           (next(ids), sequence + 1, kind, now))
                            db.commit()
                            sequence += 1
                        else:
                            db.rollback()
                        outcomes[kind if applied else "no_effect"] += 1
                        break
                    except MySQLError as error:
                        db.rollback()
                        if error.args[0] not in RETRYABLE:
                            raise
                        time.sleep(0.01 * (retry + 1))
                else:
                    continue
                break
            if (tx_index + 1) % 1000 == 0:
                print(f"worker {number} completed {tx_index + 1} of {assigned} transactions", flush=True)
    return outcomes


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--schema", type=Path, default=Path("schema.sql"))
    parser.add_argument("--total-txns", type=int, default=200_000)
    parser.add_argument("--concurrency", type=int, default=20)
    parser.add_argument("--products", type=int, default=200)
    parser.add_argument("--users", type=int, default=2000)
    args = parser.parse_args()
    parameters = {name: getattr(args, name) for name in ("concurrency", "total_txns", "products", "users")}
    print("Workload parameters " + json.dumps(parameters), flush=True)
    prepare(args)
    ids = count(time.time_ns())
    deadline = time.monotonic() + 10_800
    results = Counter()
    with ThreadPoolExecutor(args.concurrency) as pool:
        for job in [pool.submit(workload, args, number, ids, deadline) for number in range(args.concurrency)]:
            results.update(job.result())
    if set(TYPES) - results.keys() or results.total() != args.total_txns:
        raise AssertionError(f"incomplete transaction workload: {dict(results)}")
    print("Workload statistics " + json.dumps(results, sort_keys=True), flush=True)


if __name__ == "__main__":
    main()
