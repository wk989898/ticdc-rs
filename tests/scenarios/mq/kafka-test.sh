#!/usr/bin/env bash
# Run against an existing TiDB cluster, with one private Kafka broker.
set -euo pipefail
cd "$(dirname "$0")/../../.."
for tool in docker cargo python3 mysql rg; do command -v "$tool" >/dev/null; done
[[ ${PORT_OFFSET:-0} =~ ^[0-9]+$ ]]
kafka_port=$((9094+10#${PORT_OFFSET:-0}))
controller_port=$((kafka_port+1))
for port in "$kafka_port" "$controller_port"; do
  if (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null; then echo "Kafka test port occupied: $port" >&2; exit 1; fi
done
mkdir -p .demo
run=$(mktemp -d "$PWD/.demo/kafka-broker.XXXXXX")
cid=
cleanup() { if [[ -n "$cid" ]]; then docker logs "$cid" >"$run/broker.log" 2>&1 || true; docker rm -f "$cid" >/dev/null 2>&1 || true; fi; }
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
cid=$(docker run -d --network host -e KAFKA_ENABLE_KRAFT=yes -e KAFKA_CFG_NODE_ID=1 \
  -e KAFKA_CFG_PROCESS_ROLES=broker,controller -e "KAFKA_CFG_CONTROLLER_QUORUM_VOTERS=1@127.0.0.1:$controller_port" \
  -e "KAFKA_CFG_LISTENERS=PLAINTEXT://127.0.0.1:$kafka_port,CONTROLLER://127.0.0.1:$controller_port" \
  -e "KAFKA_CFG_ADVERTISED_LISTENERS=PLAINTEXT://127.0.0.1:$kafka_port" \
  -e KAFKA_CFG_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
  -e KAFKA_CFG_CONTROLLER_LISTENER_NAMES=CONTROLLER -e ALLOW_PLAINTEXT_LISTENER=yes \
  -e KAFKA_CFG_AUTO_CREATE_TOPICS_ENABLE=false -e KAFKA_CFG_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
  -e KAFKA_CFG_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 -e KAFKA_CFG_TRANSACTION_STATE_LOG_MIN_ISR=1 \
  -e 'KAFKA_HEAP_OPTS=-Xms256m -Xmx512m' "${KAFKA_IMAGE:-registry-mirror.pingcap.net/bitnami/kafka:3.4.0}")
ready=0
for ((round=0;round<90;round++)); do
  if docker logs "$cid" 2>&1 | rg -q 'Kafka Server started'; then ready=1; break; fi
  [[ $(docker inspect -f '{{.State.Running}}' "$cid") == true ]] || { docker logs "$cid"; exit 1; }
  sleep 1
done
[[ "$ready" == 1 ]] || { echo 'Kafka broker startup failed' >&2; exit 1; }
cargo build --locked --bins --examples
CONTROL_TEST_KIND=kafka KAFKA_BROKERS="127.0.0.1:$kafka_port" KAFKA_CONTAINER="$cid" python3 -B tests/scenarios/run.py kafka-test.py
CONTROL_TEST_KIND=registry KAFKA_BROKERS="127.0.0.1:$kafka_port" KAFKA_CONTAINER="$cid" python3 -B tests/scenarios/run.py registry-fencing-test.py
CONTROL_TEST_KIND=canal KAFKA_BROKERS="127.0.0.1:$kafka_port" KAFKA_CONTAINER="$cid" python3 -B tests/scenarios/run.py canal-test.py
CONTROL_TEST_KIND=kafka-database-names KAFKA_BROKERS="127.0.0.1:$kafka_port" python3 -B tests/scenarios/run.py database-names-mq-test.py
CONTROL_TEST_KIND=integrity-mq KAFKA_BROKERS="127.0.0.1:$kafka_port" KAFKA_CONTAINER="$cid" python3 -B tests/scenarios/run.py integrity-mq-test.py
CONTROL_TEST_KIND=exchange-mq KAFKA_BROKERS="127.0.0.1:$kafka_port" python3 -B tests/scenarios/run.py exchange-mq-test.py
