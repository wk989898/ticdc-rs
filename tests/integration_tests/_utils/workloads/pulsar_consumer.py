"""Replay fixture Pulsar partitions through the typed Rust Canal decoder."""

import argparse
from contextlib import ExitStack
import json
import logging
from pathlib import Path
from queue import Queue
import signal
from threading import Event, Thread
import tomllib
from urllib.parse import parse_qs, unquote, urlsplit
import uuid

import pulsar

from kafka_consumer import DecoderProcesses, replay
from sql import connect
from sync_diff import rows


def receive(args, source, options, sink, events, stop):
    decoders = DecoderProcesses(events, stop)
    try:
        broker = f"{source.scheme}://{source.netloc}"
        topic = unquote(source.path.lstrip("/"))
        settings = sink.get("pulsar-config", {})
        token = options.get("auth-token")
        oauth = settings.get("oauth2", {})
        private_key = args.oauth2_private_key or oauth.get("oauth2-private-key")
        if private_key:
            private_key = str(private_key) if str(private_key).startswith("file://") else Path(private_key).resolve().as_uri()
            auth = pulsar.AuthenticationOauth2(json.dumps(dict(
                issuer_url=args.oauth2_issuer_url or oauth.get("oauth2-issuer-url"), private_key=private_key,
                audience=args.oauth2_audience or oauth.get("oauth2-audience", "cdc-api-uri"))))
        elif token:
            auth = pulsar.AuthenticationToken(token)
        elif certificate := (args.auth_tls_certificate_path or settings.get("auth-tls-certificate-path")):
            key = args.auth_tls_private_key_path or settings.get("auth-tls-private-key-path")
            auth = pulsar.AuthenticationTLS(certificate, key)
        else:
            auth = None
        with ExitStack() as stack:
            ca = args.ca or options.get("tls-trust-certs-file-path") or settings.get("tls-trust-certs-file-path")
            client = pulsar.Client(broker, authentication=auth, tls_trust_certs_file_path=ca)
            stack.callback(client.close)
            assignment = client.get_topic_partitions(topic)
            ids = {physical: index for index, physical in enumerate(assignment)}
            if not ids:
                raise ValueError(f"Pulsar topic has no partitions: {topic}")
            events.put(set(ids.values()))
            name = "ticdc-rs-test-" + uuid.uuid4().hex
            consumer = client.subscribe(assignment, name, initial_position=pulsar.InitialPosition.Earliest,
                                        receiver_queue_size=128)
            stack.callback(consumer.close)
            extension = str(options.get("enable-tidb-extension", sink.get("enable-tidb-extension", False))).lower()
            command = ["cdc", "decode-canal", "--extension", extension]
            while not stop.is_set():
                try:
                    message = consumer.receive(timeout_millis=500)
                except pulsar.Timeout:
                    continue
                partition = ids[message.topic_name()]
                decoders.send(partition, command, None, message.data())
                decoders.flush((partition,))
                consumer.acknowledge(message)
    except Exception as error:
        events.put(error)
    finally:
        decoders.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--upstream-uri", required=True)
    parser.add_argument("--downstream-uri", required=True)
    parser.add_argument("--config", type=Path)
    parser.add_argument("--log-file", type=Path)
    parser.add_argument("--log-level", default="info")
    parser.add_argument("--tz", default="UTC")
    parser.add_argument("--ca")
    parser.add_argument("--auth-tls-certificate-path")
    parser.add_argument("--auth-tls-private-key-path")
    parser.add_argument("--oauth2-private-key")
    parser.add_argument("--oauth2-issuer-url")
    parser.add_argument("--oauth2-client-id")
    parser.add_argument("--oauth2-audience")
    args = parser.parse_args()
    logging.basicConfig(filename=args.log_file, level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
    source, target = urlsplit(args.upstream_uri), urlsplit(args.downstream_uri)
    options = {key: values[-1] for key, values in parse_qs(source.query).items()}
    sink = tomllib.loads(args.config.read_text()).get("sink", {}) if args.config else {}
    protocol = options.get("protocol", sink.get("protocol", "canal-json"))
    if protocol != "canal-json":
        parser.error(f"unsupported Pulsar test codec {protocol!r}")
    ordered = str(options.get("enable-tidb-extension", sink.get("enable-tidb-extension", False))).lower() == "true"
    events, stop = Queue(128), Event()
    signal.signal(signal.SIGTERM, lambda _signal, _frame: stop.set())
    reader = Thread(target=receive, args=(args, source, options, sink, events, stop), daemon=True)
    try:
        with connect(target.hostname, target.port or 3306, user=unquote(target.username or "root"),
                     password=unquote(target.password or "")) as db:
            rows(db, "SET SESSION time_zone='+00:00'")
            reader.start()
            replay(db, events, stop, ordered)
    except Exception:
        logging.exception("Pulsar fixture consumer failed")
        raise
    finally:
        stop.set()


if __name__ == "__main__":
    main()
