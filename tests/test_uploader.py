import os
import time
from types import SimpleNamespace

from transitstream.upload.uploader import finished_parts, upload_new


def make_batch(root, name, data=b"x", age=600):
    batch = root / name
    batch.mkdir(parents=True)
    part = batch / "part-00000.snappy.parquet"
    part.write_bytes(data)
    (batch / "_SUCCESS").write_bytes(b"")
    (batch / ".part-00000.snappy.parquet.crc").write_bytes(b"c")
    old = time.time() - age
    os.utime(part, (old, old))
    return batch


class FakeFiles:
    def __init__(self):
        self.uploaded = {}

    def create_directory(self, path):
        pass

    def list_directory_contents(self, path):
        return [SimpleNamespace(name=p.rsplit("/", 1)[1]) for p in self.uploaded]

    def upload(self, path, contents, overwrite=False):
        self.uploaded[path] = contents.read()


def test_only_settled_parquet_parts_are_returned(tmp_path):
    make_batch(tmp_path, "batch_0000000001")
    make_batch(tmp_path, "batch_0000000002", age=5)  # still being written
    busy = make_batch(tmp_path, "batch_0000000003")
    (busy / "_temporary").mkdir()
    assert [p.parent.name for p in finished_parts(tmp_path, time.time())] == [
        "batch_0000000001"
    ]


def test_old_batches_beyond_the_lookback_are_left_alone(tmp_path):
    make_batch(tmp_path, "batch_0000000001", age=7200)
    assert finished_parts(tmp_path, time.time(), max_age_s=3600) == []


def test_names_carry_a_content_hash_and_existing_files_are_skipped(tmp_path):
    make_batch(tmp_path / "before_reset", "batch_0000000001", b"first")
    make_batch(
        tmp_path / "after_reset", "batch_0000000001", b"second"
    )  # same batch id, new content
    parts = finished_parts(tmp_path / "before_reset", time.time()) + finished_parts(
        tmp_path / "after_reset", time.time()
    )
    client = SimpleNamespace(files=FakeFiles())
    assert upload_new(client, "vehicle_positions", parts, "/v") == 2
    names = sorted(client.files.uploaded)
    assert names[0] != names[1] and names[0].startswith(
        "/v/vehicle_positions/batch_0000000001_"
    )
    assert (
        upload_new(client, "vehicle_positions", parts, "/v") == 0
    )  # nothing new the second time
