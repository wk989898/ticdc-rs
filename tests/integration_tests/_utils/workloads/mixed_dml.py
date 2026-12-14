"""Generate the original mix of DML while tests restart or move CDC captures."""

import random
import time

from sql import identifier


def execute(case, table, host, port):
    qualified = f"test.{identifier(table)}"
    sequence = 3

    def sql(statement):
        case.call("run_sql_ignore_error", statement, host, port, check=False)

    sql(f"INSERT INTO {qualified} (data) VALUES ('initial_data_1_0'), ('initial_data_2_1'), ('initial_data_3_2')")
    while True:
        operation = random.randrange(3)
        stamp = f"{int(time.time())}_{random.randrange(32768)}_{sequence}"
        if operation == 0:
            count = random.randint(1, 5)
            values = ", ".join(f"('insert_{stamp}_{index}')" for index in range(count))
            sql(f"INSERT INTO {qualified} (data) VALUES {values}")
            sequence += count
        elif operation == 1:
            assignments = (
                f"data='updated_data_{stamp}' WHERE id=(SELECT id FROM {qualified} ORDER BY RAND() LIMIT 1)",
                "id=id+1000 WHERE data LIKE '%initial_data%'",
                f"data='batch_updated_{stamp}' WHERE data LIKE '%insert_%'",
                f"data='complex_{stamp}' WHERE id>(SELECT MIN(id) FROM {qualified}) AND data NOT LIKE '%complex_%'",
                f"data='data_based_update_{stamp}' WHERE data LIKE '%updated_%' OR data LIKE '%batch_%'",
                f"data=CONCAT('arithmetic_',id,'_',{int(time.time())},'_{sequence}') WHERE id % 2 = 0",
            )
            sql(f"UPDATE {qualified} SET {random.choice(assignments)}")
            sequence += 1
        else:
            sql(f"DELETE FROM {qualified} WHERE id=(SELECT id FROM {qualified} ORDER BY RAND() LIMIT 1) "
                f"AND (SELECT COUNT(*) FROM {qualified}) > 1")
            sequence += 1
        time.sleep(0.1)
