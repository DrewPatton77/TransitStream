"""
Upload finished landing files to a databricks volume.

Spark writes each batch as data/landing/<topic>/batch_<id>/part-*.parquet. A file is uploaded as
<topic>/<batch>_<sha256[:12]>.parquet: unique even when batch ids restart after a checkpoint reset,
which matters because Auto Loader skips names it has seen. Files that already exist remotely are skipped,
so the remote volume is the record of what has been uploaded and the loop is safe to restart.
"""

import hashlib
import io
import os
import time
from pathlib import Path

REMOTE_ROOT = os.environ.get("DATABRICKS_LANDING", "/Volumes/workspace/transit/landing")
SETTLE_S = 60  # a batch is finished when its files have not changed for this amount of time in seconds


def finished_parts(
    topic_dir: Path,
    now: float,
    settle_s: float = SETTLE_S,
    max_age_s: float | None = None,
) -> list[Path]:
    """
    Parquet files of every batch directory that has stopped changing
    """
    parts = []
    for batch in sorted(p for p in topic_dir.glob("batch_*") if p.is_dir()):
        if (batch / "_temporary").exists():
            continue
        files = [
            f
            for f in batch.iterdir()
            if f.is_file()
            and f.suffix == ".parquet"
            and not f.name.startswith((".", "_"))
        ]
        if not files:
            continue
        age = now - max(f.stat().st_mtime for f in files)
        if age >= settle_s and (max_age_s is None or age <= max_age_s):
            parts.extend(sorted(files))

    return parts


def upload_new(
    client, topic: str, parts: list[Path], remote_root: str = REMOTE_ROOT
) -> int:
    """
    Upload the parts that are not in the remote folder yet. Returns how many were uploaded
    """
    directory = f"{remote_root}/{topic}"
    client.files.create_directory(directory)
    existing = {entry.name for entry in client.files.list_directory_contents(directory)}
    uploaded = 0
    for part in parts:
        data = part.read_bytes()
        name = f"{part.parent.name}_{hashlib.sha256(data).hexdigest()[:12]}.parquet"
        if name in existing:
            continue
        client.files.upload(f"{directory}/{name}", io.BytesIO(data), overwrite=False)
        uploaded += 1
    return uploaded


def main() -> None:
    from databricks.sdk import WorkspaceClient

    landing = Path(os.environ.get("LANDING_DIR", "data/landing"))
    every = float(os.environ.get("UPLOAD_EVERY_S", "900"))  # 0 = run once and exit
    lookback_s = float(os.environ.get("UPLOAD_LOOKBACK_H", "72")) * 3600  # 0 = no limit
    client = (
        WorkspaceClient()
    )  # reads DATABRICKS_HOST and DATABRICKS_TOKEN from the environment
    while True:
        now = time.time()
        for topic_dir in sorted(p for p in landing.iterdir() if p.is_dir()):
            parts = finished_parts(topic_dir, now, max_age_s=lookback_s or None)
            try:
                count = upload_new(client, topic_dir.name, parts)
            except Exception as error:  # noqa: BLE001 |  network or API failure - try again next cycle
                print(f"uploader: {topic_dir.name} failed: {error}", flush=True)
                continue
            print(
                f"uploader: {topic_dir.name}: {len(parts)} finished files, {count} uploaded",
                flush=True,
            )
        if every <= 0:
            break
        time.sleep(every)


if __name__ == "__main__":
    main()
