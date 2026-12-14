#!/usr/bin/env bash
# Real TiKV capture -> an owned Pulsar broker, with durable SQL metadata.
set -euo pipefail
cd "$(dirname "$0")/../../.."
for tool in docker cargo python3 mysql curl; do command -v "$tool" >/dev/null; done
[[ ${PORT_OFFSET:-0} =~ ^[0-9]+$ ]]
offset=$((10#${PORT_OFFSET:-0}))
broker_port=$((6650+offset)) admin_port=$((8080+offset))
for port in "$broker_port" "$admin_port"; do
 if (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null; then echo "Pulsar test port occupied: $port" >&2; exit 1; fi
done
mkdir -p .demo
run=$(mktemp -d "$PWD/.demo/pulsar-broker.XXXXXX")
cid=
cleanup() { if [[ -n "$cid" ]]; then docker logs "$cid" >"$run/broker.log" 2>&1 || true; docker rm -f "$cid" >/dev/null 2>&1 || true; fi; }
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
cid=$(docker run -d -p"127.0.0.1:$broker_port:$broker_port" -p"127.0.0.1:$admin_port:$admin_port" \
 -e "PULSAR_PREFIX_brokerServicePort=$broker_port" -e "PULSAR_PREFIX_webServicePort=$admin_port" \
 -e PULSAR_PREFIX_advertisedAddress=127.0.0.1 -e PULSAR_PREFIX_defaultRetentionTimeInMinutes=60 \
 -e PULSAR_PREFIX_defaultRetentionSizeInMB=256 -e PULSAR_PREFIX_backlogQuotaCheckIntervalInSeconds=1 \
 -e 'PULSAR_MEM=-Xms256m -Xmx512m -XX:MaxDirectMemorySize=512m' -e 'JAVA_TOOL_OPTIONS=-XX:ActiveProcessorCount=4' \
 --entrypoint /bin/bash "${PULSAR_IMAGE:-registry-mirror.pingcap.net/apachepulsar/pulsar:3.3.0}" \
 -c 'bin/apply-config-from-env.py conf/standalone.conf && exec bin/pulsar standalone --no-functions-worker')
ready=0
for ((round=0;round<180;round++)); do
 # Standalone exposes HTTP before creating the default tenant/namespace.
 if curl -fsS "http://127.0.0.1:$admin_port/admin/v2/namespaces/public/default" >/dev/null 2>&1; then ready=1; break; fi
 [[ $(docker inspect -f '{{.State.Running}}' "$cid") == true ]] || { docker logs "$cid"; exit 1; }
 sleep 1
done
[[ "$ready" == 1 ]] || { docker logs "$cid"; exit 1; }
cargo build --locked --bins --examples
export PULSAR_BROKER="pulsar://127.0.0.1:$broker_port" PULSAR_ADMIN="http://127.0.0.1:$admin_port" PULSAR_CONTAINER="$cid"
CONTROL_TEST_KIND=pulsar python3 -B tests/scenarios/run.py pulsar-test.py
CONTROL_TEST_KIND=exchange-pulsar python3 -B tests/scenarios/run.py exchange-pulsar-test.py
CONTROL_TEST_KIND=pulsar_auth python3 -B tests/scenarios/run.py pulsar-auth-test.py
