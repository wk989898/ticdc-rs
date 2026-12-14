"""Serve Avro schemas by Confluent-compatible subject and schema ID in test containers."""

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import re
from threading import Lock
from urllib.parse import unquote_plus, urlsplit


class Registry(ThreadingHTTPServer):
    def __init__(self):
        super().__init__(("127.0.0.1", 8088), Handler)
        self.lock = Lock()
        self.by_definition = {}
        self.by_id = {}
        self.subjects = {}

    def register(self, subject, definition):
        canonical = json.dumps(json.loads(definition), sort_keys=True, separators=(",", ":"))
        with self.lock:
            identifier = self.by_definition.get(canonical)
            if identifier is None:
                identifier = len(self.by_id) + 1
                self.by_definition[canonical] = identifier
                self.by_id[identifier] = definition
            versions = self.subjects.setdefault(subject, [])
            if identifier not in versions:
                versions.append(identifier)
            return identifier


class Handler(BaseHTTPRequestHandler):
    def respond(self, status, data):
        payload = json.dumps(data, separators=(",", ":")).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/vnd.schemaregistry.v1+json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def request_json(self):
        count = int(self.headers.get("Content-Length", "0"))
        if not 0 < count <= 2 << 20:
            raise ValueError("invalid schema body length")
        return json.loads(self.rfile.read(count))

    def do_GET(self):
        path = urlsplit(self.path).path
        if path == "/":
            self.respond(200, {})
            return
        if match := re.fullmatch("/schemas/ids/([0-9]+)", path):
            with self.server.lock:
                definition = self.server.by_id.get(int(match[1]))
            if definition is not None:
                self.respond(200, {"schema": definition})
                return
        self.respond(404, {"error_code": 40403, "message": "Schema not found"})

    def do_PUT(self):
        try:
            if self.path != "/config" or self.request_json().get("compatibility") != "NONE":
                raise ValueError("the test registry expects compatibility NONE")
        except (ValueError, TypeError, AttributeError) as error:
            self.respond(422, {"message": str(error)})
        else:
            self.respond(200, {"compatibility": "NONE"})

    def do_POST(self):
        match = re.fullmatch("/subjects/([^/]+)/versions", urlsplit(self.path).path)
        if not match:
            self.respond(404, {"error_code": 40401, "message": "Subject not found"})
            return
        try:
            identifier = self.server.register(unquote_plus(match[1]), self.request_json()["schema"])
        except (KeyError, TypeError, ValueError) as error:
            self.respond(422, {"message": str(error)})
        else:
            self.respond(200, {"id": identifier})

    def do_DELETE(self):
        match = re.fullmatch("/subjects/([^/]+)", urlsplit(self.path).path)
        if match:
            with self.server.lock:
                entries = self.server.subjects.pop(unquote_plus(match[1]), [])
            if entries:
                self.respond(200, list(range(1, len(entries) + 1)))
                return
        self.respond(404, {"error_code": 40401, "message": "Subject not found"})


if __name__ == "__main__":
    with Registry() as registry:
        registry.serve_forever()
