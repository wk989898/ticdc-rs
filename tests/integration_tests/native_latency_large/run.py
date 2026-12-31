"""Measure four concurrent writers with 1,024 rows per table in every transaction."""
from harness import Case
from latency_load import run


with Case(__file__) as case:
    run(case, lambda _: 1024)
