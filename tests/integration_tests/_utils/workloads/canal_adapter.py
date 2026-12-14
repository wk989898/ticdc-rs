"""Start the published Canal Adapter for the Kafka compatibility case."""

import os
from pathlib import Path
import shutil
import time

from confluent_kafka.admin import AdminClient, NewTopic

APPLICATION = """\
server:
  address: 127.0.0.1
  port: 8081
spring:
  jackson:
    date-format: yyyy-MM-dd HH:mm:ss
    time-zone: UTC
    default-property-inclusion: non_null
canal.conf:
  mode: kafka
  flatMessage: true
  syncBatchSize: 1000
  retries: -1
  accessKey: ""
  secretKey: ""
  consumerProperties:
    kafka.bootstrap.servers: 127.0.0.1:9092
    kafka.enable.auto.commit: false
    kafka.auto.commit.interval.ms: 1000
    kafka.auto.offset.reset: earliest
    kafka.request.timeout.ms: 40000
    kafka.session.timeout.ms: 30000
    kafka.isolation.level: read_committed
    kafka.max.poll.records: 1000
  canalAdapters:
  - instance: test
    groups:
    - groupId: g1
      outerAdapters:
      - name: rdb
        key: mysql1
        properties:
          jdbc.driverClassName: com.mysql.jdbc.Driver
          jdbc.url: jdbc:mysql://127.0.0.1:3306/test?useUnicode=true&characterEncoding=UTF-8&useSSL=false&serverTimezone=UTC
          jdbc.username: root
          jdbc.password: ""
          druid.stat.enable: false
          threads: 1
"""

MAPPING = """\
dataSourceKey: defaultDS
destination: test
groupId: g1
outerAdapterKey: mysql1
concurrent: false
dbMapping:
  mirrorDb: true
  database: test
"""


def start(case):
    distribution = Path(os.environ["CANAL_ADAPTER_HOME"])
    home = case.work / "canal-adapter"
    config = home / "conf"
    shutil.copytree(distribution / "conf", config, copy_function=shutil.copyfile)
    config.chmod(0o755)
    (config / "rdb").chmod(0o755)
    (home / "bin").mkdir()
    (home / "tmp").mkdir()
    (home / "plugin").symlink_to(distribution / "plugin", target_is_directory=True)
    (config / "application.yml").write_text(APPLICATION)
    (config / "rdb/mytest_user.yml").write_text(MAPPING)

    # With no TiDB extension there is no resolved marker to order multiple partitions.
    kafka = AdminClient({"bootstrap.servers": "127.0.0.1:9092"})
    kafka.create_topics([NewTopic("test", 1, 1)], operation_timeout=15, request_timeout=20)["test"].result(
        timeout=20
    )
    topic = kafka.list_topics("test", timeout=10).topics["test"]
    if topic.error or len(topic.partitions) != 1:
        raise AssertionError("Canal Adapter must receive one ordered Kafka partition")

    log = home / "java.stdout.log"
    command = [
        "java",
        "-Xms128m",
        "-Xmx512m",
        "-Xss1m",
        "-XX:ActiveProcessorCount=2",
        "-XX:MaxDirectMemorySize=256m",
        "-Djava.awt.headless=true",
        "-Djava.net.preferIPv4Stack=true",
        "-Dfile.encoding=UTF-8",
        "-Duser.timezone=UTC",
        f"-Djava.io.tmpdir={home / 'tmp'}",
        "-cp",
        os.pathsep.join((str(config), str(distribution / "lib/*"))),
        "com.alibaba.otter.canal.adapter.launcher.CanalAdapterApplication",
    ]
    process = case.spawn(
        command, {"output": (log, "wb"), "stderr": -2, "env": {"BASE": str(home)}}, cwd=home / "bin"
    )
    ready = "Started CanalAdapterApplication"
    mapping = "Rdb mapping config loaded"
    deadline = time.monotonic() + 90
    saw_application = saw_mapping = False
    with log.open(errors="replace") as stream:
        while time.monotonic() < deadline and process.poll() is None:
            for line in stream:
                saw_application |= ready in line
                saw_mapping |= mapping in line
            if saw_application and saw_mapping:
                print("Canal Adapter 1.1.8 ready on Kafka topic test with one partition", flush=True)
                return
            time.sleep(0.25)
    raise RuntimeError(f"Canal Adapter did not load its mirror mapping. Log: {log}")
