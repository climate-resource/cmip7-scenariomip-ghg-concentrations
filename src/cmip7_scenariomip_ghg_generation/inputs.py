"""
Access to input data, either local or downloaded

Downloads are always checked against a checksum.
Files which are already there with the right checksum are not downloaded again.
"""

from __future__ import annotations

import logging
import shutil
import tarfile
import tempfile
from pathlib import Path

import pooch

from cmip7_scenariomip_ghg_generation.config import FileDownload, FolderDownload, LocalInput

logger = logging.getLogger(__name__)


def get_file(source: LocalInput | FileDownload, downloads: Path, name: str) -> Path:
    """
    Get an input that is a single file

    Parameters
    ----------
    source
        Where the file comes from

    downloads
        Folder for downloads

    name
        Filename to use if the file is downloaded

    Returns
    -------
    :
        Path to the file
    """
    if isinstance(source, LocalInput):
        return _existing(source.path)

    return _download(source.url, source.sha256, downloads / name)


def get_extracted_archive(source: LocalInput | FileDownload, downloads: Path, name: str) -> Path:
    """
    Get an input that is a `.tar.gz` archive

    Parameters
    ----------
    source
        Where the archive comes from. If local, this is the already extracted folder

    downloads
        Folder for downloads

    name
        Name to use for the archive (without extension) if it is downloaded

    Returns
    -------
    :
        Path to the folder with the archive's contents
    """
    if isinstance(source, LocalInput):
        return _existing(source.path)

    archive = _download(source.url, source.sha256, downloads / f"{name}.tar.gz")
    # The checksum is in the name so a different archive is never mistaken for this one
    out = downloads / f"{name}-{source.sha256[:12]}"
    if not out.exists():
        # Only move into place once complete, so an interrupted extraction is never used
        tmp = Path(tempfile.mkdtemp(dir=downloads, prefix=f"{name}-extracting-"))
        try:
            with tarfile.open(archive) as tar:
                tar.extractall(tmp, filter="data")  # checksum verified and filtered

            tmp.rename(out)
        finally:
            shutil.rmtree(tmp, ignore_errors=True)

    return out


def get_matching_file(source: LocalInput | FolderDownload, downloads: Path, pattern: str) -> Path:
    """
    Get the one file that matches a pattern from an input that is a set of files

    Parameters
    ----------
    source
        Where the files come from

    downloads
        Folder for downloads

    pattern
        Filename pattern, must match exactly one file

    Returns
    -------
    :
        Path to the file
    """
    if isinstance(source, LocalInput):
        return find_one(_existing(source.path), pattern)

    available = {}
    for line in _existing(source.checksums).read_text().splitlines():
        sha256, rel_path = line.split(maxsplit=1)
        available[Path(rel_path)] = sha256

    matches = [p for p in available if p.match(pattern)]
    if len(matches) != 1:
        msg = f"Expected one file matching {pattern!r} in {source.checksums}, found {matches}"
        raise FileNotFoundError(msg)

    rel_path = matches[0]

    return _download(f"{source.url.rstrip('/')}/{rel_path.as_posix()}", available[rel_path], downloads / rel_path)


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


def _download(url: str, sha256: str, out: Path) -> Path:
    """Download a file (if needed) and check its checksum"""
    if not out.exists():
        logger.info("downloading %s", url)

    return Path(pooch.retrieve(url, known_hash=f"sha256:{sha256}", fname=out.name, path=out.parent))
