import http.server
from pathlib import Path
import sys
import time

work = Path(sys.argv[2])


class Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        body = b"{}"
        if self.path in ("/pending-200", "/pending-401"):
            gate = work / self.path[1:]
            gate.with_suffix(".entered").touch()
            deadline = time.monotonic() + 20
            while not gate.with_suffix(".release").exists():
                if time.monotonic() > deadline:
                    self.send_error(504)
                    return
                time.sleep(0.05)
            status = int(self.path[-3:])
        elif self.path == "/denied":
            status = 401
        elif self.path == "/unexpected":
            status = 200
            body = b'{"reason":"unexpected-registry-reply"}'
        elif self.path == "/":
            status = 200
        else:
            self.send_error(404)
            return
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        if self.path.startswith("/subjects/") and self.path.endswith("/versions"):
            body = b"Internal Server Error"
            self.send_response(500)
            self.send_header("Content-Type", "text/plain")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        self.send_error(404)

    def log_message(self, format, *args):
        sys.stderr.write("%s - - [%s] %s\n" %
                         (self.address_string(), self.log_date_time_string(), format % args))


with http.server.ThreadingHTTPServer(("127.0.0.1", int(sys.argv[1])), Handler) as httpd:
    httpd.serve_forever()
