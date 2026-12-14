"""Run the real MySQL and Debezium Connect services in the broker namespace."""

import json
import subprocess
import time


def docker(*args, **kwargs):
    return subprocess.run(["docker", *args], check=True, text=True, **kwargs)


def ready(container, *command):
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        result = subprocess.run(["docker", "exec", container, *command], capture_output=True, text=True)
        if result.returncode == 0:
            return result.stdout
        time.sleep(1)
    raise TimeoutError(f"{container} did not become ready: {result.stderr[-1000:]}")


def create(broker, cpuset):
    mysql, connect = broker + "-mysql", broker + "-connect"
    common = ["--cpus=2", "--memory=2g", "--network", "container:" + broker]
    if cpuset:
        common.append("--cpuset-cpus=" + cpuset)
    docker("run", "-d", "--name", mysql, *common, "--tmpfs", "/var/lib/mysql:rw,size=512m",
           "--env", "MYSQL_ALLOW_EMPTY_PASSWORD=yes", "--env", "MYSQL_USER=mysqluser", "--env", "MYSQL_PASSWORD=mysqlpw",
           "quay.io/debezium/example-mysql:2.4", "--port=3310", "--innodb-buffer-pool-size=134217728", capture_output=True)
    ready(mysql, "mysqladmin", "ping", "-h127.0.0.1", "-P3310", "-uroot", "--silent")
    docker("exec", mysql, "mysql", "-h127.0.0.1", "-P3310", "-uroot", "-e",
           "CREATE USER IF NOT EXISTS 'debezium'@'%' IDENTIFIED BY 'dbz'; "
           "ALTER USER 'debezium'@'%' IDENTIFIED WITH mysql_native_password BY 'dbz'; "
           "GRANT SELECT, RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'debezium'@'%'; "
           "FLUSH PRIVILEGES;", capture_output=True)
    for topic in ("output_debezium", "schemahistory.test", "my_connect_configs", "my_connect_offsets", "my_connect_statuses"):
        policy = ("--config", "cleanup.policy=compact") if topic.startswith("my_connect_") else ()
        docker("exec", broker, "/opt/bitnami/kafka/bin/kafka-topics.sh", "--bootstrap-server", "127.0.0.1:9092",
               "--create", "--if-not-exists", "--topic", topic, "--partitions", "1", "--replication-factor", "1",
               *policy, capture_output=True)
    settings = dict(BOOTSTRAP_SERVERS="127.0.0.1:9092", GROUP_ID="1", CONFIG_STORAGE_TOPIC="my_connect_configs",
                    OFFSET_STORAGE_TOPIC="my_connect_offsets", STATUS_STORAGE_TOPIC="my_connect_statuses",
                    CONFIG_STORAGE_REPLICATION_FACTOR="1", OFFSET_STORAGE_REPLICATION_FACTOR="1",
                    STATUS_STORAGE_REPLICATION_FACTOR="1", HEAP_OPTS="-Xms128m -Xmx512m",
                    KAFKA_OPTS="-XX:ActiveProcessorCount=2", LANG="C.UTF-8", REST_ADVERTISED_HOST_NAME="127.0.0.1")
    environment = [value for key, setting in settings.items() for value in ("--env", f"{key}={setting}")]
    docker("run", "-d", "--name", connect, *common, *environment, "quay.io/debezium/connect:2.4", capture_output=True)
    ready(connect, "curl", "-fsS", "http://127.0.0.1:8083/connectors")
    return json.loads(ready(connect, "curl", "-fsS", "http://127.0.0.1:8083/"))


def remove(broker, out):
    evidence = {}
    for kind in ("connect", "mysql"):
        name = f"{broker}-{kind}"
        info = subprocess.run(["docker", "inspect", name], capture_output=True, text=True)
        if info.returncode:
            continue
        container = json.loads(info.stdout)[0]
        log = subprocess.run(["docker", "logs", "--tail", "4000", name], capture_output=True, text=True)
        (out / f"debezium-{kind}.log").write_text(log.stdout + log.stderr)
        result = subprocess.run(["docker", "rm", "--force", "--volumes", name], capture_output=True, text=True)
        evidence[kind] = dict(image_id=container["Image"], state=container["State"], removed=result.returncode == 0)
    return evidence
