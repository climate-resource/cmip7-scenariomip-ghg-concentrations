"""
Tests of `cmip7_scenariomip_ghg_generation.inputs`
"""

from __future__ import annotations

import hashlib
import tarfile

import pytest

from cmip7_scenariomip_ghg_generation import inputs
from cmip7_scenariomip_ghg_generation.config import FileDownload, FolderDownload, LocalInput


def sha256(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


@pytest.fixture
def downloads(tmp_path):
    return tmp_path / "downloads"


def make_available(downloads, rel_path, content):
    """Put a file in the downloads folder, as if it had been downloaded before"""
    out = downloads / rel_path
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(content)

    return out


def test_local_file(tmp_path, downloads):
    local = tmp_path / "file.txt"
    local.write_text("hi")

    assert inputs.get_file(LocalInput(local), downloads, name="unused") == local


def test_missing_local_file(tmp_path, downloads):
    with pytest.raises(FileNotFoundError, match="does not exist"):
        inputs.get_file(LocalInput(tmp_path / "nope"), downloads, name="unused")


def test_verified_file_is_not_downloaded_again(downloads):
    existing = make_available(downloads, "file.txt", "hi")
    # The URL isn't valid, so this only works if there is no download
    source = FileDownload(url="invalid://nowhere", sha256=sha256(existing))

    assert inputs.get_file(source, downloads, name="file.txt") == existing


def test_file_with_wrong_checksum_is_not_used(downloads):
    make_available(downloads, "file.txt", "tampered")
    source = FileDownload(url="invalid://nowhere", sha256="0" * 64)

    with pytest.raises(ValueError, match="invalid"):
        inputs.get_file(source, downloads, name="file.txt")


def test_matching_file(tmp_path, downloads):
    existing = make_available(downloads, "a/ccl4_x_gm_1750-2022.nc", "hi")
    checksums = tmp_path / "checksums"
    checksums.write_text(f"{sha256(existing)}  a/ccl4_x_gm_1750-2022.nc\n{'0' * 64}  a/cfc11_x_gm_1750-2022.nc\n")
    source = FolderDownload(url="invalid://nowhere", checksums=checksums)

    assert inputs.get_matching_file(source, downloads, "ccl4_*_gm_1750-*.nc") == existing
    with pytest.raises(FileNotFoundError, match="Expected one file"):
        inputs.get_matching_file(source, downloads, "*_gm_1750-*.nc")


def test_archive_is_extracted_once(tmp_path, downloads):
    content = tmp_path / "content.txt"
    content.write_text("hi")
    archive = downloads / "data.tar.gz"
    downloads.mkdir()
    with tarfile.open(archive, "w:gz") as tar:
        tar.add(content, arcname="folder/content.txt")

    source = FileDownload(url="invalid://nowhere", sha256=sha256(archive))
    first = inputs.get_extracted_archive(source, downloads, name="data")
    assert inputs.find_one(first, "content.txt").read_text() == "hi"

    (first / "marker").touch()
    assert inputs.get_extracted_archive(source, downloads, name="data") == first
    assert (first / "marker").exists()
    # Nothing is left behind
    assert sorted(p.name for p in downloads.iterdir()) == sorted([archive.name, first.name])
