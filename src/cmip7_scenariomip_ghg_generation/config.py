"""
Configuration of a run

A run is fully described by one TOML file (see `configs/`).
There are no defaults in the code: every key is required and unknown keys are errors.
"""

from __future__ import annotations

import tomllib
from dataclasses import dataclass, fields
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[2]
"""Root of the repository. Relative paths in configuration files are relative to this"""


class ConfigError(ValueError):
    """Raised when a configuration file is not valid"""


@dataclass(frozen=True)
class RunConfig:
    """What to produce and where"""

    id: str
    """ID of the run, also the name of its output folder"""

    gases: tuple[str, ...]
    """Gases to produce"""

    output_root: Path
    """Folder in which the run's output folder is created"""

    downloads: Path
    """Folder for downloaded inputs (shared by all runs)"""


@dataclass(frozen=True)
class EsgfConfig:
    """Settings for the ESGF-ready files"""

    version: str
    """Version of the dataset"""

    institution_id: str
    """Institution ID"""

    files_start_year: int
    """First year in the files"""

    input4mips_cvs_source: str
    """Where to get the input4MIPs controlled vocabularies (CVs) from"""

    doi: str
    """DOI to write in the files"""


@dataclass(frozen=True)
class Scenario:
    """Where a CMIP scenario comes from"""

    model: str
    """Model name in the emissions data"""

    scenario: str
    """Scenario name in the emissions data"""


@dataclass(frozen=True)
class ScenarioEmissionsConfig:
    """Settings for the emission scenarios"""

    harmonisation_year: int
    """Year in which the emission scenarios are harmonised to historical emissions"""


@dataclass(frozen=True)
class MagiccConfig:
    """Settings for running MAGICC (`pixi run run-magicc`), which is a separate step"""

    executable: Path
    """MAGICC executable"""

    probabilistic_distribution: Path
    """File with the parameter sets of the probabilistic distribution (one MAGICC run per set)"""

    n_workers: int
    """Number of MAGICC runs in parallel"""

    output: Path
    """Folder in which to save the results"""


ZENODO_DOMAINS = ("production", "sandbox")
"""Zenodo sites we can publish to (sandbox: Zenodo's test site, https://sandbox.zenodo.org)"""


@dataclass(frozen=True)
class PublishingConfig:
    """Settings for publishing a run on Zenodo (`pixi run reserve-doi`, `bundle`, `upload-to-zenodo`)"""

    zenodo_domain: str
    """Zenodo site to use, one of `ZENODO_DOMAINS`"""

    zenodo_any_deposition_id: str
    """Any record ID in the series of Zenodo versions we upload to (each release is a new version)"""

    zenodo_metadata: Path
    """Zenodo metadata (`zenodo.json`). The version and the related identifiers are filled in when bundling"""

    bundle_root: Path
    """Folder in which the Zenodo-ready bundle of the run is created"""


@dataclass(frozen=True)
class LocalInput:
    """Input that is already on disk"""

    path: Path
    """File or folder"""


@dataclass(frozen=True)
class Download:
    """Input to download"""

    url: str
    """URL of the file. If there is one file per gas, `{gas}` stands for the gas"""


@dataclass(frozen=True)
class InputsConfig:
    """Input data"""

    wmo_2022: LocalInput | Download
    """Spreadsheet with the WMO (2022) mixing ratios"""

    western_et_al_2024: LocalInput | Download
    """Zip file with the Western et al. (2024) projections"""

    scenario_emissions: LocalInput | Download
    """CSV file with the emission scenarios and historical emissions, from the emissions team"""

    fossil_emissions: LocalInput | Download
    """CSV file with the scenarios' and historical emissions, split into fossil and biosphere"""

    magicc_output: LocalInput | Download
    """Folder with the results of `pixi run run-magicc` (local only)"""

    historical_concentrations: LocalInput | Download
    """CMIP7 historical concentrations: annual, global means"""

    historical_concentrations_monthly: LocalInput | Download
    """CMIP7 historical concentrations: monthly, global means"""

    historical_concentrations_monthly_zonal: LocalInput | Download
    """CMIP7 historical concentrations: monthly, 15-degree latitudinal grid"""

    historical_interim: LocalInput | Download
    """Seasonality and latitudinal gradients behind the historical concentrations"""


@dataclass(frozen=True)
class Config:
    """Configuration of a run"""

    run: RunConfig
    """What to produce and where"""

    esgf: EsgfConfig
    """Settings for the ESGF-ready files"""

    scenarios: dict[str, Scenario]
    """Scenarios, by CMIP scenario name"""

    scenario_emissions: ScenarioEmissionsConfig
    """Settings for the emission scenarios"""

    magicc: MagiccConfig
    """Settings for running MAGICC"""

    inputs: InputsConfig
    """Input data"""

    publishing: PublishingConfig | None
    """
    Settings for publishing on Zenodo

    `None` only for configuration files without a [publishing] table,
    i.e. those saved in the output folders of runs made before publishing was added.
    """

    @property
    def bundle(self) -> Path:
        """Output folder of the run"""
        return self.run.output_root / self.run.id

    @property
    def zenodo_bundle(self) -> Path:
        """Zenodo-ready bundle of the run"""
        if self.publishing is None:
            msg = "[publishing] is missing"
            raise ConfigError(msg)

        return self.publishing.bundle_root / self.run.id


def interim_dir(bundle: Path, gas: str) -> Path:
    """
    Get the folder for a gas' intermediate data

    Parameters
    ----------
    bundle
        Output folder of a run

    gas
        Gas

    Returns
    -------
    :
        Folder
    """
    return bundle / "data" / "interim" / gas


def load_config(path: Path) -> Config:
    """
    Load and check a configuration file

    Parameters
    ----------
    path
        Path to the TOML file

    Returns
    -------
    :
        Configuration

    Raises
    ------
    ConfigError
        The file is not a valid configuration
    """
    try:
        raw = tomllib.loads(path.read_text())
    except tomllib.TOMLDecodeError as exc:
        msg = f"{path} is not valid TOML: {exc}"
        raise ConfigError(msg) from exc

    # [publishing] may be missing in configuration files saved by runs made before it was added
    _check_keys(raw, {f.name for f in fields(Config)}, "top level", optional={"publishing"})
    _check_keys(raw["inputs"], {f.name for f in fields(InputsConfig)}, "[inputs]")

    if not isinstance(raw["scenarios"], dict) or not raw["scenarios"]:
        msg = "[scenarios]: at least one scenario is needed"
        raise ConfigError(msg)

    config = Config(
        run=_build(RunConfig, raw["run"], "[run]"),
        esgf=_build(EsgfConfig, raw["esgf"], "[esgf]"),
        scenarios={k: _build(Scenario, v, f"[scenarios] {k}") for k, v in raw["scenarios"].items()},
        scenario_emissions=_build(ScenarioEmissionsConfig, raw["scenario_emissions"], "[scenario_emissions]"),
        magicc=_build(MagiccConfig, raw["magicc"], "[magicc]"),
        inputs=InputsConfig(**{k: _build_input(v, f"[inputs.{k}]") for k, v in raw["inputs"].items()}),
        publishing=_build(PublishingConfig, raw["publishing"], "[publishing]") if "publishing" in raw else None,
    )
    if config.publishing is not None and config.publishing.zenodo_domain not in ZENODO_DOMAINS:
        msg = f"[publishing] zenodo_domain: must be one of {', '.join(ZENODO_DOMAINS)}"
        raise ConfigError(msg)

    for name in (
        "historical_concentrations",
        "historical_concentrations_monthly",
        "historical_concentrations_monthly_zonal",
    ):
        source = getattr(config.inputs, name)
        if isinstance(source, Download) and "{gas}" not in source.url:
            msg = f"[inputs.{name}] url: must contain {{gas}}"
            raise ConfigError(msg)

    if not isinstance(config.inputs.magicc_output, LocalInput):
        msg = "[inputs.magicc_output]: must be a local path (the `output` of a MAGICC run)"
        raise ConfigError(msg)

    if not config.run.id or Path(config.run.id).name != config.run.id:
        msg = f"[run]: id must be a plain folder name, not {config.run.id!r}"
        raise ConfigError(msg)

    return config


def load_magicc_inputs(path: Path) -> tuple[dict[str, Scenario], LocalInput | Download]:
    """
    Load what MAGICC's results depend on from a configuration file: the scenarios and the emissions input

    Unlike `load_config`, the rest of the file is not checked,
    so that configuration files saved by older versions of the code can still be read.

    Parameters
    ----------
    path
        Path to the TOML file

    Returns
    -------
    :
        Scenarios (by CMIP scenario name) and the emissions input

    Raises
    ------
    ConfigError
        The file is not valid TOML, or these two parts of it are not valid
    """
    try:
        raw = tomllib.loads(path.read_text())
    except tomllib.TOMLDecodeError as exc:
        msg = f"{path} is not valid TOML: {exc}"
        raise ConfigError(msg) from exc

    if not isinstance(raw.get("scenarios"), dict) or not raw["scenarios"]:
        msg = f"{path} [scenarios]: at least one scenario is needed"
        raise ConfigError(msg)

    if not isinstance(raw.get("inputs"), dict) or "scenario_emissions" not in raw["inputs"]:
        msg = f"{path}: [inputs.scenario_emissions] is missing"
        raise ConfigError(msg)

    scenarios = {k: _build(Scenario, v, f"{path} [scenarios] {k}") for k, v in raw["scenarios"].items()}
    emissions = _build_input(raw["inputs"]["scenario_emissions"], f"{path} [inputs.scenario_emissions]")

    return scenarios, emissions


def _check_keys(table: Any, expected: set[str], where: str, optional: set[str] = frozenset()) -> None:
    """Check that a table has exactly the expected keys (those in `optional` may be missing)"""
    if not isinstance(table, dict):
        msg = f"{where}: expected a table, got {table!r}"
        raise ConfigError(msg)

    problems = []
    if missing := sorted(expected - optional - set(table)):
        problems.append(f"missing {', '.join(missing)}")
    if unknown := sorted(set(table) - expected):
        problems.append(f"unknown {', '.join(unknown)}")
    if problems:
        msg = f"{where}: {'; '.join(problems)}"
        raise ConfigError(msg)


def _build(cls: type, table: Any, where: str) -> Any:
    """Build one of the configuration classes from a table"""
    _check_keys(table, {f.name for f in fields(cls)}, where)

    return cls(**{f.name: _convert(table[f.name], f.type, f"{where} {f.name}") for f in fields(cls)})


def _convert(value: Any, type_name: str, where: str) -> Any:
    """Check a value's type and convert it to what the configuration classes use"""
    if type_name == "tuple[str, ...]":
        if not isinstance(value, list) or not value or not all(isinstance(v, str) for v in value):
            msg = f"{where}: expected a non-empty list of strings, got {value!r}"
            raise ConfigError(msg)

        if len(set(value)) != len(value):
            msg = f"{where}: contains duplicates, {value!r}"
            raise ConfigError(msg)

        return tuple(value)

    expected = int if type_name == "int" else str
    # bool is a subclass of int
    if not isinstance(value, expected) or isinstance(value, bool):
        msg = f"{where}: expected {expected.__name__}, got {value!r}"
        raise ConfigError(msg)

    return REPO_ROOT / value if type_name == "Path" else value


def _build_input(table: Any, where: str) -> LocalInput | Download:
    """Build an input, which is either local or a download"""
    if isinstance(table, dict) and not {"path", "url"} & set(table):
        msg = f"{where}: needs either a path (local data) or a url (download)"
        raise ConfigError(msg)

    return _build(LocalInput if isinstance(table, dict) and "path" in table else Download, table, where)
