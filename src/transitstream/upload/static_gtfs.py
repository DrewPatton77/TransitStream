"""
Download Calgary Transit's static GTFS and put each table file in the Databricks landing volume.

Files go to gtfs_static/<sha256[:12] of the zip>/<table>.txt. An unchanged feed uploads nothing and a new
schedule becomes a new version folder, so every version stays available (realtime trip ids only match the
schedule version they belong to). This is safe to re-run and an interrupted upload will resume.
"""

import hashlib
import io
import os
import zipfile

URL = os.environ.get(
    "GTFS_STATIC_URL", "https://data.calgary.ca/download/npk7-z3bj/application%2Fzip"
)
REMOTE_ROOT = os.environ.get(
    "DATABRICKS_GTFS_STATIC", "/Volumes/workspace/transit/landing/gtfs_static"
)
TABLES = {
    "agency",
    "calendar",
    "calendar_dates",
    "feed_info",
    "routes",
    "shapes",
    "stop_times",
    "stops",
    "trips",
}


def extract_tables(zip_bytes: bytes) -> tuple[str, dict[str, bytes]]:
    """
    The version id (a hash of the zip) and the GTFS table files inside it
    """
    version = hashlib.sha256(zip_bytes).hexdigest()[:12]
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as archive:
        tables = {
            name: archive.read(name)
            for name in archive.namelist()
            if name.endswith(".txt") and name[: -len(".txt")] in TABLES
        }
    return version, tables


def main() -> None:
    import requests
    from databricks.sdk import WorkspaceClient

    response = requests.get(URL, timeout=180)
    response.raise_for_status()
    version, tables = extract_tables(response.content)

    client = WorkspaceClient()
    directory = f"{REMOTE_ROOT}/{version}"
    client.files.create_directory(directory)
    existing = {entry.name for entry in client.files.list_directory_contents(directory)}
    missing = {name: data for name, data in tables.items() if name not in existing}
    if not missing:
        print(f"static GTFS {version} is already in the volume ({len(tables)} files)")
        return
    for name, data in sorted(missing.items()):
        client.files.upload(f"{directory}/{name}", io.BytesIO(data), overwrite=False)
        print(f"uploaded {version}/{name} ({len(data):,} bytes)", flush=True)


if __name__ == "__main__":
    main()
