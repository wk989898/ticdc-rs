"""Check private sink options across redacted updates using the local test sinks."""

import base64
from contextlib import closing, contextmanager
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import threading
from urllib.error import HTTPError
from urllib.request import Request

from cdc_api import Client
from kafka_client import available, consumer
from open_reconstruction import frames
from sql import connect, endpoint, rows

FEED = "credential-update"
TOPIC = "credentials"
OAUTH_SECRET = base64.b64encode(b"oauth-credential-sentinel").decode()


def redacted(output):
    if "credential-sentinel" in output or OAUTH_SECRET in output:
        raise AssertionError("unredacted test credential in product output")


def cli(case, *args, reject=False):
    result = case.result("cdc_cli_changefeed", *args)
    redacted(result.stdout)
    if (result.returncode != 0) != reject:
        raise AssertionError(f"unexpected result of {args[0]}: {result.stdout[-600:]}")


def request(case, method="GET", body=None, *, status=200):
    api = Client()
    name = "" if method == "POST" else f"/{FEED}"
    path = f"/changefeeds{name}?keyspace={case.env['KEYSPACE_NAME']}"
    data = json.dumps(body).encode() if body is not None else None
    req = Request(api.url + path, data, {"Content-Type": "application/json"}, method=method)
    try:
        response = api.opener.open(req, timeout=90)
    except HTTPError as error:
        response = error
    with response:
        text = response.read().decode()
        redacted(text)
        if response.status != status:
            raise AssertionError(f"{method} {name}: expected {status}, got {response.status}: {text[:400]}")
        return json.loads(text)


def mysql_uri(password):
    host, port = endpoint("DOWN")
    return f"mysql://credential_update:{password}@{host}:{port}/"


def kafka_uri():
    return f"kafka://127.0.0.1:19092/{TOPIC}?protocol=open-protocol&partition-num=1&required-acks=1"


def set_password(password, *, create=False):
    with connect(*endpoint("DOWN")) as db:
        action = "CREATE" if create else "ALTER"
        rows(db, f"{action} USER 'credential_update'@'%%' IDENTIFIED BY %s", (password,))
        if create:
            rows(db, "GRANT ALL PRIVILEGES ON *.* TO 'credential_update'@'%'")


def settings(info):
    config = info["config"]
    kafka = config["sink"].get("kafka_config")
    if kafka and "sasl_password" in kafka:
        raise AssertionError("password field present in public Kafka configuration")
    return info["sink_uri"], config["memory_quota"], kafka


def kafka_received(client, marker):
    for message in available(client.consume(100, timeout=1)):
        for raw_key, raw_value in zip(frames(message.key(), 8), frames(message.value() or b""), strict=True):
            key = json.loads(raw_key)
            if key.get("scm") == "split_region" and key.get("tbl") == "test1" and raw_value:
                row = json.loads(raw_value).get("u", {})
                if all(row.get(column, {}).get("v") == marker for column in ("id", "val")):
                    return True
    return False


def resume_and_check(case, client, marker, user="alice"):
    expected = settings(request(case))
    if client and expected[2]["sasl_user"] != user:
        raise AssertionError("unexpected Kafka principal after update")
    cli(case, "resume", "-c", FEED)
    case.sql(f"INSERT INTO split_region.test1(id,val) VALUES ({marker},{marker})")
    target = int(case.timestamp())
    case.wait_for(60, lambda: int(request(case)["checkpoint_ts"]) > target, interval=1)
    if client:
        case.wait_for(60, lambda: kafka_received(client, marker), interval=0)
    else:
        with connect(*endpoint("DOWN")) as db:
            case.wait_for(60, lambda: rows(db, "SELECT val FROM split_region.test1 WHERE id=%s",
                                            (marker,)) == ((marker,),), interval=1)
    if settings(request(case)) != expected:
        raise AssertionError("sink settings changed during resume")
    print(f"Verified delivery of marker {marker} and checkpoint past {target}", flush=True)
    cli(case, "pause", "-c", FEED)
    case.wait_for(30, lambda: request(case)["state"] == "stopped", interval=1)


@contextmanager
def unchanged(case):
    before = request(case)
    yield
    after = request(case)
    if any(before[k] != after[k] for k in ("sink_uri", "config")):
        raise AssertionError("rejected update changed persisted sink settings")


def reject_update(case, payload):
    with unchanged(case):
        request(case, "PUT", payload, status=400)


def reject_oauth(case):
    # Exercise the real provider with an error that must not be echoed in
    # either the API response or CDC log. No external token service is used.
    called = threading.Event()

    class Unavailable(BaseHTTPRequestHandler):
        def do_POST(self):
            called.set()
            self.send_response(400)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(b'{"error":"invalid_client","error_description":"oauth-credential-sentinel"}')

        def log_message(self, *args):
            pass

    with HTTPServer(("127.0.0.1", 0), Unavailable) as server:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            oauth = {"sasl_mechanism": "OAUTHBEARER", "sasl_oauth_client_id": "alice",
                     "sasl_oauth_client_secret": OAUTH_SECRET,
                     "sasl_oauth_token_url": f"http://127.0.0.1:{server.server_port}/token?client_secret=oauth-credential-sentinel"}
            reject_update(case, {"replica_config": {"memory_quota": 8 << 20, "sink": {"kafka_config": oauth}}})
            if not called.is_set():
                raise AssertionError("OAuth update did not reach the local provider")
        finally:
            server.shutdown()
            thread.join()


def exercise(case, client):
    kafka = case.sink == "kafka"
    start = int(case.timestamp())
    first = "credential-sentinel-p1"
    invalid = "credential-sentinel-invalid"
    config = case.work / "credential-update.toml"
    if kafka:
        uri = kafka_uri()
        config.write_text(f'[sink.kafka-config]\nsasl-user="alice"\nsasl-mechanism="PLAIN"\nsasl-password="{first}"\n')
        bad = {"sink_uri": uri, "replica_config": {"sink": {"kafka_config": {
            "sasl_user": "alice", "sasl_mechanism": "PLAIN", "sasl_password": invalid}}}}
    else:
        set_password(first, create=True)
        uri = mysql_uri(first)
        config.write_text("")
        bad = {"sink_uri": mysql_uri(invalid)}
    request(case, "POST", dict(bad, changefeed_id=FEED, keyspace=case.env["KEYSPACE_NAME"], start_ts=start), status=400)
    assert request(case, status=400)["error_code"] == "CDC:ErrChangeFeedNotExists"
    cli(case, "create", "-c", FEED, f"--start-ts={start}", f"--sink-uri={uri}", f"--config={config}")
    cli(case, "pause", "-c", FEED)
    case.wait_for(30, lambda: request(case)["state"] == "stopped", interval=1)
    resume_and_check(case, client, 1073747000)

    config.write_text("memory-quota=2097152\n")
    cli(case, "update", "-c", FEED, "--no-confirm", f"--config={config}")
    assert request(case)["config"]["memory_quota"] == 2 << 20
    resume_and_check(case, client, 1073747001)
    for mib in (3, 4):
        public = {} if mib == 3 else request(case)["config"]
        public["memory_quota"] = mib << 20
        request(case, "PUT", {"replica_config": public})
        assert request(case)["config"]["memory_quota"] == mib << 20
        resume_and_check(case, client, 1073746999 + mib)

    second = "credential-sentinel-p2"
    if kafka:
        config.write_text(f'[sink.kafka-config]\nsasl-user="bob"\nsasl-password="{second}"\n')
        cli(case, "update", "-c", FEED, "--no-confirm", f"--config={config}")
    else:
        set_password(second)
        cli(case, "update", "-c", FEED, "--no-confirm", f"--sink-uri={mysql_uri(second)}")
    resume_and_check(case, client, 1073747004, "bob")

    if kafka:
        config.write_text(f'memory-quota=7340032\n[sink.kafka-config]\nsasl-password="{invalid}"\n')
        with unchanged(case):
            cli(case, "update", "-c", FEED, "--no-confirm", f"--config={config}", reject=True)
    for value in (invalid, ""):
        body = {"replica_config": {"memory_quota": 7 << 20}}
        if kafka:
            body["replica_config"]["sink"] = {"kafka_config": {"sasl_password": value}}
        else:
            body["sink_uri"] = mysql_uri(value)
        reject_update(case, body)
    resume_and_check(case, client, 1073747005, "bob")

    if kafka:
        for index, (user, value) in enumerate((("stars", "******"), ("mask", "xxxxx"))):
            update = {"sasl_user": user, "sasl_password": value}
            request(case, "PUT", {"replica_config": {"sink": {"kafka_config": update}}})
            resume_and_check(case, client, 1073747006 + index, user)
        reject_oauth(case)
        resume_and_check(case, client, 1073747008, "mask")
    else:
        masked = request(case)["sink_uri"]
        assert masked == mysql_uri("xxxxx")
        set_password("xxxxx")
        cli(case, "update", "-c", FEED, "--no-confirm", f"--sink-uri={masked}")
        resume_and_check(case, client, 1073747006)
    cli(case, "query", "-c", FEED)
    cli(case, "remove", "-c", FEED)


def check_credentials(case):
    if case.sink not in ("mysql", "kafka"):
        return
    cli(case, "remove", "-c", "test")
    if case.sink == "kafka":
        with closing(consumer(TOPIC, "127.0.0.1:9092", "credential-check", "earliest")) as client:
            exercise(case, client)
    else:
        exercise(case, None)
    logs = [case.work / name for name in ("cdc0.log", "cdc1.log")]
    for log in logs:
        with log.open(errors="replace") as lines:
            for line in lines:
                redacted(line)
    print("Verified credential updates, atomic rejections and redacted product output", flush=True)
