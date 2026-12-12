import hashlib
import io
import zipfile

from transitstream.upload.static_gtfs import extract_tables


def test_only_gtfs_tables_are_kept_and_the_version_is_the_zip_hash():
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr("stops.txt", "stop_id,stop_name\n0001,A\n")
        archive.writestr("readme.md", "not a table")
    version, tables = extract_tables(buffer.getvalue())
    assert version == hashlib.sha256(buffer.getvalue()).hexdigest()[:12]
    assert list(tables) == ["stops.txt"]
