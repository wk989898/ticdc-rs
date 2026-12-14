from harness import Case
from storage_cases import basic


basic(Case(__file__), extension=True, partitioned=True, csv=True)
