# TiDB SQL integration fixtures

The Python runner executes the SQL tests in `t/` against the source TiDB and
compares their query results and expected errors against `r/`. The integration
case then compares the replicated tables in the downstream TiDB.

Run the case from the repository root.

```sh
make integration SINK=mysql CASES=tidb_mysql_test
```
