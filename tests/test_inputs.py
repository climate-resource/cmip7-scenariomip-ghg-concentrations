"""
Tests of `cmip7_scenariomip_ghg_generation.inputs`
"""

from __future__ import annotations

import tarfile

import pytest

from cmip7_scenariomip_ghg_generation import inputs
from cmip7_scenariomip_ghg_generation.config import Download, LocalInput

# Not a real URL, so tests using it only work if nothing is downloaded
URL = "https://nowhere.invalid/v1"


@pytest.fixture
def downloads(tmp_path):
    return tmp_path / "downloads"


def make_available(downloads, rel_path):
    """Put a file in the downloads folder, as if it had been downloaded before"""
    out = downloads / "nowhere.invalid" / rel_path
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text("hi")

    return out


def test_local_file(tmp_path, downloads):
    local = tmp_path / "file.txt"
    local.touch()

    assert inputs.get_file(LocalInput(local), downloads) == local


def test_missing_local_file(tmp_path, downloads):
    with pytest.raises(FileNotFoundError, match="does not exist"):
        inputs.get_file(LocalInput(tmp_path / "nope"), downloads)


def test_existing_download_is_reused(downloads):
    existing = make_available(downloads, "v1/file.txt")

    assert inputs.get_file(Download(f"{URL}/file.txt?download=1"), downloads) == existing


def test_download_from_another_url_is_not_reused(downloads, monkeypatch):
    existing = make_available(downloads, "v1/file.txt")
    requested = []
    monkeypatch.setattr(inputs.pooch, "retrieve", lambda url, **kwargs: requested.append(url))

    url = "https://nowhere.invalid/v2/file.txt"
    assert inputs.get_file(Download(url), downloads) != existing
    assert requested == [url]


def test_file_for_gas(tmp_path, downloads):
    existing = make_available(downloads, "v1/cfc11/cfc11_gm_1750-2022.nc")
    source = Download(f"{URL}/{{gas}}/{{gas}}_gm_1750-2022.nc")
    assert inputs.get_file_for_gas(source, downloads, gas="cfc11", pattern="unused") == existing

    # Local folder, also has a gas with a similar name
    for name in ("cfc11_a_gm_1750-2022.nc", "cfc113_a_gm_1750-2022.nc"):
        (tmp_path / name).touch()

    found = inputs.get_file_for_gas(LocalInput(tmp_path), downloads, gas="cfc11", pattern="cfc11_*_gm_1750-*.nc")
    assert found.name == "cfc11_a_gm_1750-2022.nc"


def test_find_one_is_strict(tmp_path):
    for name in ("a.nc", "b.nc"):
        (tmp_path / name).touch()

    for pattern in ("*.nc", "c.nc"):
        with pytest.raises(FileNotFoundError, match="Expected one file"):
            inputs.find_one(tmp_path, pattern)


def test_archive_is_extracted_once(tmp_path, downloads):
    content = tmp_path / "content.txt"
    content.write_text("hi")
    archive = make_available(downloads, "v1/data.tar.gz")
    with tarfile.open(archive, "w:gz") as tar:
        tar.add(content, arcname="folder/content.txt")

    source = Download(f"{URL}/data.tar.gz")
    first = inputs.get_extracted_archive(source, downloads)
    assert inputs.find_one(first, "content.txt").read_text() == "hi"

    (first / "marker").touch()
    assert inputs.get_extracted_archive(source, downloads) == first
    assert (first / "marker").exists()
    # Nothing is left behind
    assert sorted(p.name for p in archive.parent.iterdir()) == ["data-extracted", "data.tar.gz"]
