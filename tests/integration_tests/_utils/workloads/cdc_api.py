"""HTTP client for the local CDC API integration fixtures."""

import json
import urllib.error
import urllib.parse
import urllib.request


def request(url, method="GET", body=None):
    """Send JSON to an absolute URL and let callers inspect HTTP errors."""
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(url, data=data, method=method, headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=10) as response:
        return json.loads(response.read() or "{}")


class Client:
    def __init__(self, address="127.0.0.1:8300"):
        self.url = f"http://{address}/api/v2"
        self.opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def request(self, method, path, body=None, *, allow_error=False, **query):
        url = self.url + path
        if query:
            url += "?" + urllib.parse.urlencode(query)
        data = None if body is None else json.dumps(body).encode()
        req = urllib.request.Request(url, data, {"Content-Type": "application/json"}, method=method)
        try:
            with self.opener.open(req, timeout=90) as response:
                if response.status != 200:
                    raise AssertionError(f"{method} {path} returned HTTP {response.status}")
                return json.load(response)
        except urllib.error.HTTPError as error:
            with error:
                if allow_error:
                    return None
                raise AssertionError(f"{method} {path} returned HTTP {error.code}: {error.read(1000)!r}") from error
