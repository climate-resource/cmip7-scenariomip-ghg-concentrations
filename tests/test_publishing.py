"""
Tests of `cmip7_scenariomip_ghg_generation.publishing` that don't need Zenodo

They use a fake run: empty netCDF files with the right names and metadata.
"""

from __future__ import annotations

import json
import re
import tarfile
from pathlib import Path

import netCDF4
import pytest

from cmip7_scenariomip_ghg_generation.config import REPO_ROOT, load_config
from cmip7_scenariomip_ghg_generation.publishing import (
    PublishingError,
    add_references_to_zenodo_metadata,
    check_release,
    create_bundle,
    upload,
)
from cmip7_scenariomip_ghg_generation.references import MEINSHAUSEN_ET_AL_SCENARIOS, NICHOLLS_ET_AL_SCENARIOS

TEMPLATE = REPO_ROOT / "configs" / "cmip7-scenariomip-1.1.0.toml"

DOI = "10.5281/zenodo.123"

GASES = ("ccl4", "sf6")

PRODUCTS = (("gnz", "mon"), ("gm", "mon"), ("gm", "yr"), ("gr1z", "mon"), ("gr1z", "yr"))

PERIODS = ((2022, 2100), (2101, 2200), (2201, 2300), (2301, 2400), (2401, 2500))


def write_config(tmp_path: Path, doi: str = DOI) -> Path:
    """Write the template configuration, with two gases and everything in `tmp_path`"""
    text = TEMPLATE.read_text()
    replacements = {
        r"gases = \[[^\]]*\]": f"gases = {json.dumps(list(GASES))}",
        r'output_root = ".*"': f'output_root = "{tmp_path / "output-bundles"}"',
        r'doi = ".*"': f'doi = "{doi}"',
        r'bundle_root = ".*"': f'bundle_root = "{tmp_path / "zenodo-bundles"}"',
        r'executable = ".*"': f'executable = "{tmp_path / "magicc" / "magicc-v1" / "bin" / "magicc"}"',
        r'(\[inputs.magicc_output\]\npath = )".*"': rf'\1"{tmp_path / "magicc-output"}"',
    }
    for pattern, replacement in replacements.items():
        text, n = re.subn(pattern, replacement, text, count=1)
        assert n == 1, pattern

    config_file = tmp_path / "config.toml"
    config_file.write_text(text)

    return config_file


def write_run(config_file: Path, doi: str = DOI) -> Path:
    """Write a fake run: its configuration, interim data, MAGICC and ESGF-ready files"""
    config = load_config(config_file)
    config.bundle.mkdir(parents=True)
    (config.bundle / "config.toml").write_text(config_file.read_text())
    for gas in GASES:
        (config.bundle / "data" / "interim" / gas).mkdir(parents=True)
        (config.bundle / "data" / "interim" / gas / "annual-mean.feather").write_text("data")

    (config.magicc.executable.parent).mkdir(parents=True)
    config.magicc.executable.write_text("magicc")
    (config.magicc.executable.parents[1] / "openscm-runner").mkdir()
    config.inputs.magicc_output.path.mkdir()
    (config.inputs.magicc_output.path / "config.toml").write_text("")

    for gas in GASES:
        for scenario in config.scenarios:
            for grid_label, frequency in PRODUCTS:
                for first_year, last_year in PERIODS:
                    write_file(config, gas, scenario, grid_label, frequency, first_year, last_year, doi)

    return config.bundle


def write_file(  # noqa: PLR0913
    config, gas, scenario, grid_label, frequency, first_year, last_year, doi: str = DOI, version: str | None = None
) -> Path:
    """Write an empty ESGF-ready file"""
    source_id = f"CR-{scenario}-1-1-0" if last_year <= 2100 else f"CR-{scenario}-ext-1-1-0"  # noqa: PLR2004
    time_range = f"{first_year}-{last_year}" if frequency == "yr" else f"{first_year}01-{last_year}12"
    path = (
        config.bundle
        / "data/processed/esgf-ready/input4MIPs/CMIP7/ScenarioMIP/CR"
        / source_id
        / "atmos"
        / frequency
        / gas
        / grid_label
        / "v20261214"
        / f"{gas}_input4MIPs_GHGConcentrations_ScenarioMIP_{source_id}_{grid_label}_{time_range}.nc"
    )
    path.parent.mkdir(parents=True, exist_ok=True)
    with netCDF4.Dataset(path, "w") as ds:
        ds.setncattr("doi", doi)
        ds.setncattr("source_version", version or config.esgf.version)

    return path


@pytest.fixture
def run(tmp_path):
    """Make a fake, complete run, and return its configuration file"""
    config_file = write_config(tmp_path)
    write_run(config_file)

    return config_file


def test_complete_run_is_ready(run):
    result = check_release(run)

    assert result.problems == []
    assert result.n_files == len(GASES) * 7 * len(PRODUCTS) * len(PERIODS)


def test_missing_file(run):
    config = load_config(run)
    next(config.bundle.rglob("sf6_*CR-vl-ext-1-1-0_gm_2201-2300.nc")).unlink()

    problems = check_release(run).problems

    assert any("sf6: 1 files fewer than ccl4" in p for p in problems)
    assert any("sf6 vl gm yr: gap or overlap" in p for p in problems)


def test_missing_gas(run):
    config = load_config(run)
    for path in config.bundle.rglob("sf6_*.nc"):
        path.unlink()

    assert "No files for these gases: sf6" in check_release(run).problems


def test_wrong_metadata(run):
    config = load_config(run)
    write_file(config, "ccl4", "vl", "gm", "yr", 2022, 2100, doi="10.5281/zenodo.999", version="1.0.0")

    problems = check_release(run).problems

    assert any("doi other than '10.5281/zenodo.123'" in p for p in problems)
    assert any("source_version other than '1.1.0'" in p for p in problems)


def test_placeholder_doi(tmp_path):
    config_file = write_config(tmp_path, doi="no-zenodo-token")
    write_run(config_file, doi="no-zenodo-token")

    assert any("placeholder" in p for p in check_release(config_file).problems)


def test_references_in_zenodo_metadata():
    metadata = {"metadata": {"related_identifiers": [{"identifier": "old"}]}}

    out = add_references_to_zenodo_metadata(
        metadata, [NICHOLLS_ET_AL_SCENARIOS, MEINSHAUSEN_ET_AL_SCENARIOS, NICHOLLS_ET_AL_SCENARIOS]
    )

    assert out["metadata"]["related_identifiers"] == [
        {
            "identifier": MEINSHAUSEN_ET_AL_SCENARIOS.doi,
            "scheme": "doi",
            "relation": "isDerivedFrom",
            "resource_type": "publication-article",
        },
        {
            "identifier": NICHOLLS_ET_AL_SCENARIOS.url,
            "scheme": "url",
            "relation": "isDerivedFrom",
            "resource_type": "publication-article",
        },
    ]
    # The input is not changed
    assert metadata["metadata"]["related_identifiers"] == [{"identifier": "old"}]


def test_bundle(run):
    config = load_config(run)

    bundle = create_bundle(run, allow_uncommitted=True)

    names = sorted(p.name for p in bundle.iterdir())
    run_tar_prefix = "--".join(config.bundle.relative_to(config.bundle.parents[1]).parts)
    assert names == sorted(
        [
            "README.md",
            "code.tar.gz",
            "config.toml",
            "inputs--fossil_emissions.tar.gz",
            "inputs--scenario_emissions.tar.gz",
            "inputs--wmo_2022.tar.gz",
            "magicc-v1.tar.gz",
            "magicc-output.tar.gz",
            f"{run_tar_prefix}--data--interim--ccl4.tar.gz",
            f"{run_tar_prefix}--data--interim--sf6.tar.gz",
            f"{run_tar_prefix}--data--processed--esgf-ready.tar.gz",
            "pixi.lock",
            "pyproject.toml",
            "reserved-zenodo-doi.txt",
            "zenodo.json",
        ]
    )
    assert (bundle / "reserved-zenodo-doi.txt").read_text() == "123"

    metadata = json.loads((bundle / "zenodo.json").read_text())["metadata"]
    assert metadata["version"] == "1.1.0"
    assert {r["identifier"] for r in metadata["related_identifiers"]} >= {MEINSHAUSEN_ET_AL_SCENARIOS.doi}

    with tarfile.open(bundle / "magicc-v1.tar.gz") as tar:
        assert tar.getnames() == ["magicc-v1/bin", "magicc-v1/bin/magicc"]

    with tarfile.open(bundle / "inputs--wmo_2022.tar.gz") as tar:
        assert tar.getnames() == [str(config.inputs.wmo_2022.path.relative_to(REPO_ROOT))]

    readme = (bundle / "README.md").read_text()
    assert '"code.tar.gz",' in readme
    assert "historical_interim`: https://zenodo.org/records/14892947" in readme


def test_bundle_needs_committed_code(run, monkeypatch):
    monkeypatch.setattr("cmip7_scenariomip_ghg_generation.publishing._git_state", lambda: ("abc", True), raising=True)

    with pytest.raises(PublishingError, match="uncommitted changes"):
        create_bundle(run)


def test_bundle_exists(run):
    create_bundle(run, allow_uncommitted=True)

    with pytest.raises(FileExistsError):
        create_bundle(run, allow_uncommitted=True)


def test_no_upload_with_placeholder_doi(tmp_path, monkeypatch):
    config_file = write_config(tmp_path, doi="no-zenodo-token")
    write_run(config_file, doi="no-zenodo-token")
    create_bundle(config_file, allow_uncommitted=True)
    # Make sure we would never reach Zenodo
    monkeypatch.delenv("ZENODO_TOKEN", raising=False)

    with pytest.raises(PublishingError, match="placeholder DOI"):
        upload(config_file)


def test_no_upload_without_token(run, monkeypatch):
    create_bundle(run, allow_uncommitted=True)
    monkeypatch.delenv("ZENODO_TOKEN", raising=False)

    with pytest.raises(PublishingError, match="ZENODO_TOKEN"):
        upload(run)
