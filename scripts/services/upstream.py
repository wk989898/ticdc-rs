"""Prepare the local Classic integration binaries for the Docker bind mount."""
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile


COMPONENTS = {
    "pd": "pd-server", "tikv": "tikv-server", "tidb": "tidb-server", "tiflash": "tiflash",
    "sync-diff-inspector": "sync_diff_inspector",
}
CACHE = Path(__file__).resolve().parents[2] / "target/integration-bin"


def bundle_dir():
    if directory := os.environ.get("UPSTREAM_BIN_DIR"):
        return Path(directory)
    version = os.environ.get("UPSTREAM_VERSION")
    if version and not re.fullmatch(r"v\d+\.\d+\.\d+(?:-[\w.-]+)?", version):
        raise ValueError("UPSTREAM_VERSION must be a TiUP release in vMAJOR.MINOR.PATCH format")
    return CACHE / (version or "default")


def validate(directory):
    for name in COMPONENTS.values():
        path = directory / name
        if not path.is_file() or not os.access(path, os.X_OK):
            raise ValueError(f"missing executable: {path}")
    if directory.parent == CACHE and not (directory / "libtiflash_proxy.so").is_file():
        raise ValueError(f"missing TiFlash library: {directory / 'libtiflash_proxy.so'}")


def prepare():
    directory = bundle_dir()
    if os.environ.get("UPSTREAM_BIN_DIR"):
        validate(directory)
        return directory
    # Existing bundles may predate the addition of sync-diff-inspector.
    missing = {component: name for component, name in COMPONENTS.items()
               if not (directory / name).is_file()}
    if not missing:
        validate(directory)
        return directory
    if not shutil.which("tiup"):
        raise ValueError("Install TiUP and add tiup to PATH, or set UPSTREAM_BIN_DIR to a local bundle.")

    version = os.environ.get("UPSTREAM_VERSION")
    specs = {name: f"{name}:{version}" if version else name for name in missing}
    subprocess.run(["tiup", "install", *specs.values()], check=True)
    CACHE.mkdir(parents=True, exist_ok=True)
    # Only this directory is mounted in Docker. Follow links into TiUP's installation
    # and publish the bundle only after all binaries and libraries have been copied.
    with tempfile.TemporaryDirectory(dir=CACHE) as staging:
        stage = Path(staging)
        for component, name in missing.items():
            binary = subprocess.check_output(["tiup", "--binary", specs[component]], text=True)
            source = Path(binary.strip())
            shutil.copy2(source, stage / name)
            if component == "tiflash":
                for library in source.parent.glob("*.so*"):
                    shutil.copy2(library, stage / library.name)
        if directory.exists():
            for path in stage.iterdir():
                path.replace(directory / path.name)
        else:
            validate(stage)
            stage.rename(directory)
    validate(directory)
    return directory


if __name__ == "__main__":
    try:
        print(f"Local service binaries: {prepare()}")
    except (ValueError, OSError, subprocess.CalledProcessError) as error:
        raise SystemExit(str(error))
