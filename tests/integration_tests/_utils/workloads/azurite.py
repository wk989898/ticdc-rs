"""Private Azure Blob emulator and independent object downloads for handoff tests."""
import base64
import json
from pathlib import Path
import socket
from urllib.parse import urlencode


ACCOUNT = "testaccount"
KEY = base64.b64encode(bytes(range(64))).decode()
PORT = 10000
ENDPOINT = f"http://127.0.0.1:{PORT}/{ACCOUNT}"
MODULES = "/opt/bin/azurite/node_modules"


def ready():
    try:
        with socket.create_connection(("127.0.0.1", PORT), 1):
            return True
    except OSError:
        return False


def start_azurite(case):
    case.spawn(("node", f"{MODULES}/azurite/dist/src/blob/main.js", "--location", case.work / "blob",
                "--blobHost", "127.0.0.1", "--blobPort", PORT, "--skipApiVersionCheck"),
               {"env": {"AZURITE_ACCOUNTS": f"{ACCOUNT}:{KEY}"}})
    case.wait_for(20, ready, interval=1)
    case.env["NODE_PATH"] = MODULES
    case.env["AZURITE_FIXTURE"] = (f"DefaultEndpointsProtocol=http;AccountName={ACCOUNT};"
                                   f"AccountKey={KEY};BlobEndpoint={ENDPOINT}")
    client = Path(__file__).with_name("blobs.js")
    case.call("node", client, "create")
    return urlencode({"endpoint": ENDPOINT + "/", "account-name": ACCOUNT, "account-key": KEY})


def download_blobs(case, mirror):
    client = Path(__file__).with_name("blobs.js")
    data = json.loads(case.call("node", client, "read", capture=True))
    for path in mirror.rglob("*"):
        if path.is_file() and str(path.relative_to(mirror)) not in data:
            path.unlink()
    for key, value in data.items():
        path = mirror / key
        assert path.resolve().is_relative_to(mirror)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(base64.b64decode(value))
