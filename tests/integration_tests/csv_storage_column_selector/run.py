from harness import Case
from kafka_selection import storage_selector


if __name__ == "__main__":
    storage_selector(Case(__file__), "csv")
