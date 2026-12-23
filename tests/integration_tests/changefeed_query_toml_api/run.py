"""Check JSON/TOML content negotiation, round trips and secret omission."""

import json
import re
import tomllib
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from harness import Case


def check(condition, message):
    if not condition:
        raise AssertionError(message)


def redacted(text):
    check("credential-sentinel" not in text and "topsecretpass" not in text, "unredacted credential")
    return text


def query(case, name, accept=None, *, path=None, update=None, status=200):
    path = path or f"/api/v2/changefeeds/{name}"
    url = f"http://127.0.0.1:8300{path}?keyspace={case.env['KEYSPACE_NAME']}"
    request = Request(url, headers={"Accept": accept} if accept else {})
    if update is not None:
        request.method = "PUT"
        request.add_header("Content-Type", "application/json")
        request.data = json.dumps(update).encode()
    try:
        response = urlopen(request, timeout=20)
    except HTTPError as error:
        response = error
    with response:
        text = redacted(response.read().decode())
        check(response.status == status, f"{path}: expected HTTP {status}, got {response.status}")
    if accept == "application/toml":
        check(not text.lstrip().startswith("{"), f"{name}: application/toml returned JSON")
        return tomllib.loads(text)
    return text if path == "/debug/info" else json.loads(text)


def cli(case, *args):
    result = case.result("cdc_cli_changefeed", *args)
    redacted(result.stdout)
    check(result.returncode == 0, f"{args[0]} failed: {result.stdout}")


def check_credentials(case):
    name = "cf-credentials"
    cli(case, "create", "-c", name, "--config", case.directory / "conf/credentials.toml",
        "--sink-uri=blackhole://user:uri-credential-sentinel@localhost/?password=query-credential-sentinel&kafka-client=franz")
    data = query(case, name)
    toml = query(case, name, "application/toml")
    cli(case, "query", "-c", name)
    for path in ("/api/v2/changefeeds", "/debug/info", "/api/v2/unsafe/metadata"):
        query(case, name, path=path)
    kafka = data["config"]["sink"]["kafka_config"]
    check(kafka["sasl_user"] == "visible-user" and kafka["sasl_oauth_client_id"] == "visible-client"
          and kafka["glue_schema_registry_config"]["registry_name"] == "visible-registry"
          and "kafka-client=franz" in data["sink_uri"], "lost public Kafka settings")
    private = {
        "consistent": ["storage"],
        "sink.kafka_config": ["sasl_password", "sasl_gssapi_password", "sasl_oauth_client_secret",
                              "sasl_oauth_token_url", "key"],
        "sink.kafka_config.large_message_handle": ["claim_check_storage_uri"],
        "sink.kafka_config.glue_schema_registry_config": ["access_key", "secret_access_key", "token"],
        "sink.pulsar_config": ["authentication-token", "basic-password"],
        "sink.pulsar_config.oauth2": ["oauth2-private-key", "oauth2-issuer-url"],
    }
    for output, separator in [(data, "_"), (toml, "-")]:
        for path, keys in private.items():
            node = output["config"]
            for part in path.replace("_", separator).split("."):
                node = node[part]
            for key in keys:
                check(key.replace("_", separator) not in node, f"exposed {path}.{key}")
    cli(case, "pause", "-c", name)
    update = case.work / "update.toml"
    update.write_text("memory-quota = 2097152\n")
    cli(case, "update", "-c", name, "--config", update, "--no-confirm")
    updated = query(case, name)
    check(updated["config"]["memory_quota"] == 2097152, "quota update lost")
    for snapshot in (data, updated):
        pulsar = snapshot["config"]["sink"]["pulsar_config"]
        check(pulsar["tls-certificate-path"] == "visible-pulsar-key"
              and pulsar["tls-private-key-path"] == "visible-pulsar-cert", "lost public Pulsar settings")
    bad = "s3:///missing-bucket?secret-access-key=redo-credential-sentinel"
    for payload, status, code in [
        ({"replica_config": {"consistent": {"level": "eventual", "storage": bad}}}, 500, "ErrInvalidReplicaConfig"),
        ({"sink_uri": bad + "&protocol=canal-json"}, 400, "ErrSinkURIInvalid"),
    ]:
        error = query(case, name, update=payload, status=status)
        check(error["error_code"] == "CDC:" + code, "unexpected storage error")
        after = query(case, name)
        check(all(after[k] == updated[k] for k in ("config", "sink_uri")), "invalid update persisted")
    cli(case, "resume", "-c", name)
    metadata = query(case, name, path="/api/v2/unsafe/metadata")
    check(any(re.search(r'"sasl-password"\s*:\s*"\*{6}"', row["value"]) for row in metadata),
          "missing masked password in metadata")
    config = case.work / "registry.toml"
    config.write_text('[sink]\nschema-registry = "https://user:schema-credential-sentinel@registry.example"\n')
    cli(case, "create", "-c", "cf-schema", "--sink-uri=blackhole://", "--config", config)
    for fmt, key in [("application/json", "schema_registry"), ("application/toml", "schema-registry")]:
        check(key not in query(case, "cf-schema", fmt)["config"]["sink"], "registry URI not omitted")
    for feed in ("cf-schema", name):
        cli(case, "remove", "-c", feed)


with Case(__file__) as case:
    case.call("start_tidb_cluster", "--workdir", case.work)
    case.server()
    overrides = case.directory / "conf/overrides.toml"
    cli(case, "create", "-c", "cf-default", "--sink-uri=blackhole://")
    case.retry(10, "check_changefeed_state", case.env["PD"], "cf-default", "normal", "null")
    for fmt in (None, "application/json"):
        default = query(case, "cf-default", fmt)
        check(default["id"] == "cf-default" and default["config"], "missing default JSON settings")
    default = query(case, "cf-default", "application/toml")
    check(default["id"] == "cf-default" and "gid" not in default, "invalid top-level TOML fields")
    for field in ("sink_uri", "start_ts", "upstream_id", "case_sensitive", "check_gc_safe_point", "worker_num"):
        check(field not in json.dumps(default), f"unexpected snake_case key {field}")
    cfg = default["config"]
    check({"filter", "mounter", "sink", "case-sensitive", "check-gc-safe-point"} <= cfg.keys()
          and "worker-num" in cfg["mounter"], "missing TOML sections")
    for key, value in [("sync-point-interval", "10m0s"), ("sync-point-retention", "24h0m0s"),
                       ("changefeed-error-stuck-duration", "30m0s")]:
        check(cfg.get(key, value) == value, f"invalid duration {key}")
    check(re.match(r"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d", default["checkpoint-time"]), "checkpoint time")
    for name in ("cf-overrides", "cf-realistic"):
        uri = "blackhole://root:topsecretpass@10.0.0.9:3306/" if name == "cf-realistic" else "blackhole://"
        cli(case, "create", "-c", name, f"--sink-uri={uri}", "--config", overrides)
        case.retry(10, "check_changefeed_state", case.env["PD"], name, "normal", "null")
    data = query(case, "cf-overrides")
    toml = query(case, "cf-overrides", "application/toml")
    for key in ("id", "keyspace", "sink_uri", "start_ts", "upstream_id", "state"):
        check(data[key] == toml[key.replace("_", "-")], f"different {key}")
    cfg = toml["config"]
    for path in ("case-sensitive", "mounter.worker-num", "filter.rules", "scheduler.enable-table-across-nodes",
                 "scheduler.region-threshold"):
        left, right, expected = data["config"], cfg, tomllib.loads(overrides.read_text())
        for part in path.split("."):
            left, right, expected = left[part.replace("-", "_")], right[part], expected[part]
        check(left == right == expected, f"inconsistent {path}")
    query(case, "cf-realistic")
    check("xxxxx" in query(case, "cf-realistic", "application/toml")["sink-uri"], "missing URI mask")
    imported = case.work / "reimport.toml"
    imported.write_text(f"case-sensitive = {json.dumps(cfg['case-sensitive'])}\n"
                        f"[mounter]\nworker-num = {cfg['mounter']['worker-num']}\n"
                        f"[filter]\nrules = {json.dumps(cfg['filter']['rules'])}\n")
    cli(case, "create", "-c", "cf-reimport", "--sink-uri=blackhole://", "--config", imported)
    case.retry(10, "check_changefeed_state", case.env["PD"], "cf-reimport", "normal", "null")
    check_credentials(case)
    for name in ("cf-default", "cf-overrides", "cf-realistic", "cf-reimport"):
        cli(case, "remove", "-c", name)
    case.call("cleanup_process", case.binary)
    for pattern in ("cdc*.log", "stdout*.log"):
        for log in case.work.glob(pattern):
            redacted(log.read_text(errors="replace"))
    case.call("check_logs", case.work)
    case.success()
