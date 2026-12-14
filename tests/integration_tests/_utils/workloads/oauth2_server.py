"""Loopback OAuth2 issuer for the isolated Pulsar integration fixtures."""

import base64
import hashlib
import hmac
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import sys
import time
from urllib.parse import parse_qs


def urlsafe(data):
    return base64.urlsafe_b64encode(data).rstrip(b"=")


def compact(data):
    return urlsafe(json.dumps(data, separators=(",", ":")).encode())


class Handler(BaseHTTPRequestHandler):
    def respond(self, status, payload):
        body = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path != "/.well-known/openid-configuration":
            self.respond(404, {"error": "not_found"})
            return
        self.respond(200, {"issuer": self.server.issuer, "token_endpoint": self.server.issuer + "/token",
                           "grant_types_supported": ["client_credentials"],
                           "token_endpoint_auth_methods_supported": ["client_secret_post", "client_secret_basic"]})

    def do_POST(self):
        if self.path != "/token":
            self.respond(404, {"error": "not_found"})
            return
        length = int(self.headers.get("Content-Length", "0"))
        if not 0 < length <= 8192:
            self.respond(400, {"error": "invalid_request"})
            return
        data = self.rfile.read(length)
        if self.headers.get_content_type() == "application/json":
            fields = json.loads(data)
        else:
            fields = {name: values[-1] for name, values in parse_qs(data.decode()).items()}
        authorization = self.headers.get("Authorization", "").removeprefix("Basic ")
        if authorization:
            fields["client_id"], _, fields["client_secret"] = base64.b64decode(authorization).decode().partition(":")
        expected = self.server.credentials
        if (fields.get("grant_type") != "client_credentials"
                or not hmac.compare_digest(fields.get("client_id", ""), expected["client_id"])
                or not hmac.compare_digest(fields.get("client_secret", ""), expected["client_secret"])):
            self.respond(401, {"error": "invalid_client"})
            return
        now = int(time.time())
        expiry = 3600
        header = compact({"alg": "HS256", "typ": "JWT"})
        claims = compact({"iss": self.server.issuer, "sub": expected["client_id"], "aud": expected["audience"],
                          "iat": now, "exp": now + expiry})
        signed = header + b"." + claims
        signature = hmac.digest(self.server.signing_key, signed, hashlib.sha256)
        token = signed + b"." + urlsafe(signature)
        self.respond(200, {"access_token": token.decode(), "token_type": "Bearer", "expires_in": expiry})


def main():
    config = json.loads(Path(sys.argv[1]).read_text())
    secret = base64.b64decode(sys.argv[2], validate=True)
    with ThreadingHTTPServer(("127.0.0.1", 9096), Handler) as server:
        server.credentials = config
        server.issuer = config["issuer_url"]
        server.signing_key = secret
        server.serve_forever()


if __name__ == "__main__":
    main()
