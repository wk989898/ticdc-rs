from harness import Case
from kafka_selection import selector


selector(Case(__file__), "avro")
