"""
Access to input data, either local or downloaded

Downloads are kept in a folder that mirrors their URLs, so it is always clear where a file came from
and a file is never mistaken for one from another URL.
Files that are already there are not downloaded again.
Their contents are not checked, so don't edit them: to use other data, use a local path in the configuration.
"""

from __future__ import annotations

import logging
import shutil
import tarfile
import tempfile
from pathlib import Path
from urllib.parse import urlparse

import pooch

from cmip7_scenariomip_ghg_generation.config import Download, LocalInput

logger = logging.getLogger(__name__)


def get_file(source: LocalInput | Download, downloads: Path) -> Path:
    """
    Get an input that is a single file

    Parameters
    ----------
    source
        Where the file comes from

    downloads
        Folder for downloads

    Returns
    -------
    :
        Path to the file
    """
    if isinstance(source, LocalInput):
        return _existing(source.path)

    return _download(source.url, downloads)


def get_file_for_gas(source: LocalInput | Download, downloads: Path, gas: str, pattern: str) -> Path:
    """
    Get an input that has one file per gas

    Parameters
    ----------
    source
        Where the files come from. If local, this is a folder

    downloads
        Folder for downloads

    gas
        Gas

    pattern
        Filename pattern with which to find the gas' file in a local folder

    Returns
    -------
    :
        Path to the file
    """
    if isinstance(source, LocalInput):
        return find_one(_existing(source.path), pattern)

    return _download(source.url.replace("{gas}", gas), downloads)


def get_extracted_archive(source: LocalInput | Download, downloads: Path) -> Path:
    """
    Get an input that is a `.tar.gz` archive

    Parameters
    ----------
    source
        Where the archive comes from. If local, this is the already extracted folder

    downloads
        Folder for downloads

    Returns
    -------
    :
        Path to the folder with the archive's contents
    """
    if isinstance(source, LocalInput):
        return _existing(source.path)

    archive = _download(source.url, downloads)
    out = archive.with_name(archive.name.removesuffix(".tar.gz") + "-extracted")
    if not out.exists():
        # Only move into place once complete, so an interrupted extraction is never used
        tmp = Path(tempfile.mkdtemp(dir=archive.parent, prefix="extracting-"))
        try:
            with tarfile.open(archive) as tar:
                tar.extractall(tmp, filter="data")  # filtered, so can't write elsewhere

            tmp.rename(out)
        finally:
            shutil.rmtree(tmp, ignore_errors=True)

    return out


def find_one(folder: Path, pattern: str) -> Path:
    """
    Find the one file in a folder (or its sub-folders) that matches a pattern

    Parameters
    ----------
    folder
        Folder to search

    pattern
        Filename pattern

    Returns
    -------
    :
        Path to the file

    Raises
    ------
    FileNotFoundError
        There isn't exactly one matching file
    """
    matches = sorted(folder.rglob(pattern))
    if len(matches) != 1:
        msg = f"Expected one file matching {pattern!r} in {folder}, found {matches}"
        raise FileNotFoundError(msg)

    return matches[0]


def _existing(path: Path) -> Path:
    """Check that a path exists"""
    if not path.exists():
        msg = f"Input does not exist: {path}"
        raise FileNotFoundError(msg)

    return path


def download_path(url: str, downloads: Path) -> Path:
    """
    Get where a download is (or will be) saved

    Parameters
    ----------
    url
        URL of the file

    downloads
        Folder for downloads

    Returns
    -------
    :
        Path of the downloaded file
    """
    parsed = urlparse(url)

    return downloads / parsed.netloc / parsed.path.lstrip("/")


def _download(url: str, downloads: Path) -> Path:
    """Download a file, if it isn't there yet"""
    out = download_path(url, downloads)
    if not out.exists():
        logger.info("downloading %s", url)
        # Only moves the file into place once the download is complete
        pooch.retrieve(url, known_hash=None, fname=out.name, path=out.parent)

    return out
