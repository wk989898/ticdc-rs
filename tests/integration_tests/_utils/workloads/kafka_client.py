"""Kafka client configuration shared by the live integration consumers."""

import json
import time

from confluent_kafka import Consumer, KafkaError, KafkaException


def consumer(topic, brokers, group, offset, query=None):
    config = {"bootstrap.servers": brokers, "group.id": group, "auto.offset.reset": offset,
              "enable.auto.commit": False, "fetch.message.max.bytes": 64 << 20, "fetch.max.bytes": 64 << 20,
              "queued.max.messages.kbytes": 64 << 10}
    query = query or {}
    for name, setting in (("ca", "ssl.ca.location"), ("cert", "ssl.certificate.location"),
                          ("key", "ssl.key.location"), ("sasl-mechanism", "sasl.mechanism"),
                          ("sasl-user", "sasl.username"), ("sasl-password", "sasl.password")):
        if name in query:
            config[setting] = query[name][0]
    tls = "ssl.ca.location" in config or query.get("enable-tls") == ["true"]
    if "sasl.mechanism" in config:
        config["security.protocol"] = "SASL_SSL" if tls else "SASL_PLAINTEXT"
    elif tls:
        config["security.protocol"] = "SSL"
    client = Consumer(config)
    client.subscribe(topic.split(","))
    return client


def available(messages):
    for message in messages:
        error = message.error()
        if error is None:
            yield message
        elif error.code() not in (KafkaError._PARTITION_EOF, KafkaError.UNKNOWN_TOPIC_OR_PART,
                                  KafkaError._UNKNOWN_TOPIC, KafkaError._TRANSPORT):
            raise KafkaException(error)


def check_ddl_partitions(topic, work, table, *, count, broadcast):
    """Read past the marker on every partition, including those that must not receive its DDL."""
    client = consumer(topic, "127.0.0.1:9092", f"ddl-check-{topic}", "earliest")
    expected = set(range(count)) if broadcast else {0}
    seen = {}
    resolved = [0] * count
    try:
        partitions = set(client.list_topics(topic, timeout=20).topics[topic].partitions)
        if partitions != set(range(count)):
            raise AssertionError(f"{topic}: expected {count} partitions, got {partitions}")
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            for message in available(client.consume(128, timeout=1)):
                event = json.loads(message.value())
                partition = message.partition()
                if event.get("type") == "TIDB_WATERMARK":
                    resolved[partition] = event["_tidb"]["watermarkTs"]
                if (event.get("isDdl") is True and event["database"] == "test"
                        and event["table"] == table):
                    if partition in seen:
                        raise AssertionError(f"{topic}: duplicate {table} DDL on partition {partition}")
                    seen[partition] = (event["sql"], event["_tidb"]["commitTs"])
            if seen and min(resolved) >= max(ts for _, ts in seen.values()):
                break
        filename = "ddl_partitions.json" if broadcast else "ddl_partition_zero.json"
        (work / filename).write_text(json.dumps(seen, sort_keys=True))
        if (seen.keys() != expected or len(set(seen.values())) != 1
                or not 0 < seen[0][1] <= min(resolved)):
            raise AssertionError(f"{topic}: expected {table} DDL on {expected}, got {seen}, watermarks {resolved}")
        return seen[0]
    finally:
        client.close()
