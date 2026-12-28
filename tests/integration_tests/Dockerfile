# Runtime for ticdc-rs integration tests. Database/CDC binaries
# are supplied separately, so their exact versions and hashes can be recorded.
FROM ubuntu:24.04@sha256:68ee22004a9109b44973313b02ff7b1de250f1de0f5ecb628d73f579aaff33ac
RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
    bash ca-certificates curl jq lsof mariadb-client procps psmisc python3 python3-pymysql python3-hpack s3cmd \
    libatomic1 libgcc-s1 libssl3t64 libstdc++6 unzip \
    && rm -rf /var/lib/apt/lists/*
RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
    git openjdk-21-jre-headless protobuf-compiler python3-boto3 python3-certifi python3-grpcio python3-pip python3-confluent-kafka python3-lz4 python3-protobuf python3-sqlparse && rm -rf /var/lib/apt/lists/*
RUN python3 -m pip install --no-deps --no-cache-dir --only-binary=:all: \
    --target=/usr/local/lib/python3.12/dist-packages pulsar-client==3.6.1 pyelftools==0.33
WORKDIR /work
ENTRYPOINT ["/bin/bash"]
