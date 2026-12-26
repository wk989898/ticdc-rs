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


def check_ddl_broadcast(topic, work, table):
    client = consumer(topic, "127.0.0.1:9092", f"ddl-check-{topic}", "earliest")
    seen = {}
    try:
        partitions = set(client.list_topics(topic, timeout=20).topics[topic].partitions)
        if len(partitions) != 4:
            raise AssertionError(f"expected 4 partitions, got {partitions}")
        deadline = time.monotonic() + 90
        while seen.keys() != partitions and time.monotonic() < deadline:
            for message in available(client.consume(128, timeout=1)):
                event = json.loads(message.value())
                if (event.get("isDdl") is True and event["database"] == "test"
                        and event["table"] == table):
                    seen[message.partition()] = (event["sql"], event["_tidb"]["commitTs"])
        (work / "ddl_partitions.json").write_text(json.dumps(seen, sort_keys=True))
        if seen.keys() != partitions or len(set(seen.values())) != 1:
            raise AssertionError(f"{table} DDL missing or inconsistent across {partitions}: {seen}")
    finally:
        client.close()
