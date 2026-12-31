"""Compare full-transaction visibility with multiple writers and uneven batches."""
from harness import Case
from latency_load import run


with Case(__file__) as case:
    run(case, lambda index: 1024 if index % 10 == 9 else 32)
