"""Compare native CSV checkpoints and history on Azure Blob storage."""
from azurite import download_blobs, start_azurite
from harness import Case
from storage_handoff import verify_csv


with Case(__file__) as case:
    case.call("start_tidb_cluster", "--workdir", case.work)
    options = start_azurite(case)
    mirror = case.work / "mirror"
    uri = f"azblob://handoff/csv?{options}&protocol=csv&flush-interval=2s"
    outputs = {"handoff-azure": (mirror / "csv", uri)}
    verify_csv(case, "http://127.0.0.1:8300", outputs, lambda: download_blobs(case, mirror))
    case.finish()
