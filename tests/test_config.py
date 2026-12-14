"""
Tests of `cmip7_scenariomip_ghg_generation.config`
"""

from __future__ import annotations

from pathlib import Path

import pytest

from cmip7_scenariomip_ghg_generation.config import (
    REPO_ROOT,
    ConfigError,
    Download,
    LocalInput,
    load_config,
)

TEMPLATES = sorted((REPO_ROOT / "configs").glob("*.toml"))
TEMPLATE = REPO_ROOT / "configs" / "cmip7-scenariomip-1.1.0.toml"


def load_edited(tmp_path: Path, old: str, new: str) -> None:
    """Load the template after replacing some text"""
    text = TEMPLATE.read_text()
    assert old in text
    edited = tmp_path / "edited.toml"
    edited.write_text(text.replace(old, new, 1))

    return load_config(edited)


@pytest.mark.parametrize("template", TEMPLATES, ids=lambda p: p.name)
def test_templates_are_valid(template):
    load_config(template)


def test_values():
    config = load_config(TEMPLATE)

    assert "ccl4" in config.run.gases
    assert config.bundle == REPO_ROOT / "output-bundles" / "cmip7-scenariomip-1.1.0"
    assert list(config.scenarios) == ["vl", "ln", "l", "ml", "m", "hl", "h"]
    assert isinstance(config.inputs.wmo_2022, LocalInput)
    assert isinstance(config.inputs.historical_concentrations, Download)
    assert isinstance(config.inputs.historical_interim, Download)


def test_local_instead_of_download(tmp_path):
    text = TEMPLATE.read_text()
    start = text.index("[inputs.historical_interim]")
    edited = tmp_path / "edited.toml"
    edited.write_text(text[:start] + '[inputs.historical_interim]\npath = "/some/folder"\n')

    assert load_config(edited).inputs.historical_interim == LocalInput(Path("/some/folder"))


@pytest.mark.parametrize(
    "old, new, message",
    (
        ("files_start_year = 2022\n", "", "missing files_start_year"),
        ("files_start_year = 2022", "files_start_yaer = 2022", "unknown files_start_yaer"),
        ("files_start_year = 2022", 'files_start_year = "2022"', "expected int"),
        ('"ccl4",', '"ccl4", "ccl4",', "duplicates"),
        ('"ccl4",', '"ccl4", 4,', "non-empty list of strings"),
        ('id = "cmip7-scenariomip-1.1.0"', 'id = "../elsewhere"', "plain folder name"),
        ('url = "https://zenodo', '# url = "https://zenodo', "needs either a path .* or a url"),
        ('url = "https://esgf1', 'url = "https://nothing-per-gas"\n# "', "must contain {gas}"),
        ('path = "data/raw', 'url = "x"\npath = "data/raw', "unknown url"),
        ("[run]", "[run", "not valid TOML"),
        ('zenodo_domain = "production"', 'zenodo_domain = "zenodo.org"', "must be one of production, sandbox"),
        ('bundle_root = "zenodo-bundles"\n', "", "missing bundle_root"),
    ),
)
def test_mistakes_are_errors(tmp_path, old, new, message):
    with pytest.raises(ConfigError, match=message):
        load_edited(tmp_path, old, new)


def test_publishing_may_be_missing(tmp_path):
    # Configuration files saved in the output folders of runs made before publishing was added
    text = TEMPLATE.read_text()
    start = text.index("[publishing]")
    end = text.index("\n[", start + 1)
    edited = tmp_path / "edited.toml"
    edited.write_text(text[:start] + text[end + 1 :])

    config = load_config(edited)

    assert config.publishing is None
    with pytest.raises(ConfigError, match=r"\[publishing\] is missing"):
        config.zenodo_bundle
