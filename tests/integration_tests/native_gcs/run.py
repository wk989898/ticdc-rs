"""Exercise Go JSON API and Rust XML API access to one fake-gcs-server bucket."""
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import threading
from urllib.parse import quote, unquote, urlencode
from urllib.request import Request, urlopen

from harness import Case
from native_server import metadata, request
from storage_handoff import verify_csv


HOST = "127.0.0.1"
STORE = f"http://{HOST}:4443"
ENDPOINT = f"http://{HOST}:4444"
OBJECTS = "/storage/v1/b/handoff/o"


class Gateway(BaseHTTPRequestHandler):
    """fake-gcs-server 1.54 implements generation checks for JSON multipart
    uploads only. Translate XML PUTs to that API, leaving the checks to GCS.
    All other operations are forwarded without changing the request path.
    """
    def body(self):
        if self.headers.get("Transfer-Encoding") != "chunked":
            return self.rfile.read(int(self.headers.get("Content-Length", "0")))
        chunks = []
        while True:
            size = int(self.rfile.readline().split(b";")[0], 16)
            chunks.append(self.rfile.read(size))
            assert self.rfile.read(2) == b"\r\n"
            if not size:
                return b"".join(chunks)

    def proxy(self):
        method, path, body = self.command, self.path, self.body()
        assert "Authorization" not in self.headers
        content_type = self.headers.get("Content-Type", "application/octet-stream")
        upload = method == "PUT" and path.startswith("/handoff/")
        if upload:
            name = unquote(path.removeprefix("/handoff/"))
            params = {"uploadType": "multipart", "name": name}
            generation = self.headers.get("x-goog-if-generation-match")
            if generation is not None:
                params["ifGenerationMatch"] = generation
            assert self.headers.get("x-goog-acl") == "private"
            params["predefinedAcl"] = "private"
            metadata = json.dumps({"name": name, "storageClass": self.headers.get("x-goog-storage-class")})
            method, path = "POST", "/upload" + OBJECTS + "?" + urlencode(params)
            content_type = "multipart/related; boundary=ticdc-test"
            body = (b"--ticdc-test\r\nContent-Type: application/json\r\n\r\n" + metadata.encode()
                    + b"\r\n--ticdc-test\r\nContent-Type: application/octet-stream\r\n\r\n"
                    + body + b"\r\n--ticdc-test--\r\n")
        conn = HTTPConnection(HOST, 4443, timeout=15)
        try:
            conn.request(method, path, body, {"Content-Type": content_type})
            response = conn.getresponse()
            data = response.read()
            self.send_response(response.status)
            if upload:
                self.server.writes.append((name, generation, response.status))
            if upload and response.status == 200:
                obj = json.loads(data)
                self.send_header("x-goog-generation", obj["generation"])
                self.send_header("ETag", '"' + obj["etag"] + '"')
                data = b""
            else:
                for key, value in response.getheaders():
                    if key.lower() not in ("connection", "transfer-encoding", "date", "server"):
                        self.send_header(key, value)
            self.end_headers()
            self.wfile.write(data)
        finally:
            conn.close()

    do_POST = do_PUT = do_DELETE = do_GET = do_HEAD = proxy


def read(path):
    with urlopen(STORE + path, timeout=5) as response:
        return response.read()


def ready():
    try:
        return read(OBJECTS)
    except OSError:
        return False


with Case(__file__) as case:
    case.call("start_tidb_cluster", "--workdir", case.work)
    # The pinned Go client treats a wrapped 404 on its admission probe
    # as a hard error. Seed only that probe, never CSV or checkpoint data.
    probe = case.work / "seed/handoff/csv/test"
    probe.parent.mkdir(parents=True)
    probe.write_text("probe")
    case.spawn(("fake-gcs-server", "-scheme", "http", "-host", HOST, "-port", 4443,
                "-public-host", HOST, "-external-url", STORE, "-backend", "memory",
                "-data", case.work / "seed", "-log-level", "warn"))
    case.wait_for(20, ready, interval=1)
    # TiDB's GCS adapter performs ADC discovery before the Go SDK selects
    # emulator mode. No requests in emulator mode should carry credentials.
    adc = case.work / "emulator.json"
    adc.write_text(json.dumps({"type": "authorized_user", "client_id": "test",
                               "client_secret": "test", "refresh_token": "test"}))
    case.env.update(GOOGLE_APPLICATION_CREDENTIALS=str(adc), STORAGE_EMULATOR_HOST=ENDPOINT)
    options = urlencode({"endpoint": ENDPOINT + "/storage/v1/", "predefined-acl": "private",
                         "storage-class": "STANDARD", "protocol": "csv", "flush-interval": "2s"})
    mirror = case.work / "mirror"
    name = "handoff-gcs"
    local = case.work / "go-export"
    outputs = {name: (local, local.as_uri() + "?protocol=csv&flush-interval=2s")}

    def sync():
        objects = json.loads(read(OBJECTS)).get("items", [])
        present = set()
        for item in objects:
            name = item["name"]
            if name.endswith((".csv", "/metadata", ".json")):
                path = mirror / name
                assert path.resolve().is_relative_to(mirror)
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(read(OBJECTS + "/" + quote(name, safe="") + "?alt=media"))
                present.add(path)
        for path in mirror.rglob("*"):
            if path.is_file() and path not in present:
                path.unlink()

    def migrate(feeds):
        # The pinned Go client fails FileExists on a wrapped 404 for a new
        # data file. Use its pause/update/resume API with a pre-seeded target.
        # All CSV, schema and checkpoint bytes are produced by Go.
        url = f"{feeds}/{name}"
        gid = metadata(case, "info", name)["id"]["id"]
        request(url + "/pause", "POST", {})
        case.wait_for(30, lambda: request(url)["state"] == "stopped", interval=1)
        saved = request(url)["checkpoint_ts"]
        for path in local.rglob("*"):
            if path.is_file():
                key = "csv/" + str(path.relative_to(local))
                query = urlencode({"name": key, "uploadType": "media"})
                put = Request(STORE + "/upload" + OBJECTS + "?" + query, data=path.read_bytes(),
                              headers={"Content-Type": "application/octet-stream"})
                with urlopen(put, timeout=5) as response:
                    assert response.status == 200
                assert read(OBJECTS + "/" + quote(key, safe="") + "?alt=media") == path.read_bytes()
        uri = f"gcs://handoff/csv?{options}"
        request(url, "PUT", {"sink_uri": uri})
        assert request(url)["checkpoint_ts"] == saved
        assert metadata(case, "info", name)["id"]["id"] == gid
        request(url + "/resume", "POST", {})
        case.wait_for(45, lambda: request(url)["state"] == "normal", interval=1)
        print("Go migrated CSV to GCS", saved, gid, flush=True)
        return {name: (mirror / "csv", uri)}, sync

    with ThreadingHTTPServer((HOST, 4444), Gateway) as gateway:
        gateway.writes = []
        worker = threading.Thread(target=gateway.serve_forever, daemon=True)
        worker.start()
        try:
            verify_csv(case, "http://127.0.0.1:8300", outputs, lambda: None, migrate=migrate)
            probes = [(gen, code) for name, gen, code in gateway.writes if "/probe/" in name]
            assert ("0", 200) in probes and ("0", 412) in probes, probes
            versions = [gen for gen, code in probes if gen and int(gen) > 0 and code == 200]
            assert versions and all((gen, 412) in probes for gen in versions), probes
            print("GCS conditional writes", probes, flush=True)
            case.finish()
        finally:
            gateway.shutdown()
            worker.join()
