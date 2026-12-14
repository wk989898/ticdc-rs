from harness import Case
from kafka_selection import selector, storage_selector


def main():
    case = Case(__file__)
    if case.sink == "kafka":
        selector(case, "canal-json")
    elif case.sink == "storage":
        storage_selector(case, "canal-json")
    else:
        raise ValueError(f"unsupported sink for column selection: {case.sink}")


if __name__ == "__main__":
    main()
