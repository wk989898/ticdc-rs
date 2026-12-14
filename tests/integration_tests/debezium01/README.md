# Debezium integration case

The case compares Kafka output from ticdc-rs with an independent MySQL binlog feed produced by the
Debezium MySQL connector. The local runner starts Kafka, MySQL, and Kafka Connect for the comparison.

After preparing the local test image and service bundle, run the case from the repository root.

```sh
make integration SINK=kafka CASES=debezium01
```

See the [integration setup](../README.md) for prerequisites and runtime options.
