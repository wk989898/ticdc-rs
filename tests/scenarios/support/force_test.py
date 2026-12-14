"""Typed multiset comparisons for keyless SQL and redo integration tests."""
from control_test import *
from collections import Counter
from decimal import Decimal

def compare(table, fields):
    query = f'SELECT JSON_ARRAY({fields}) FROM {table}'
    def rows(target):
        def frozen(value):
            if isinstance(value, dict):return ('object', tuple(sorted((k, frozen(v)) for k, v in value.items())))
            if isinstance(value, list):return ('array', tuple(map(frozen, value)))
            return (type(value).__name__, value)
        # SQL JSON serializers may print the same DOUBLE as 1 or 1.0. Numeric
        # values compare exactly as Decimal; JSON_TYPE is a separate projection.
        return Counter(frozen(json.loads(row, parse_int=Decimal, parse_float=Decimal)) for row in sql(query, target).splitlines())
    left, right = rows(False), rows(True)
    assert left == right, (table, list((left-right).items())[:6], list((right-left).items())[:6], left.total(), right.total(), run)

