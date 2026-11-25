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
class LocalInput:
    """Input that is already on disk"""

    path: Path
    """File or folder"""


@dataclass(frozen=True)
class FileDownload:
    """Input that is a single file to download"""

    url: str
    """URL of the file"""

    sha256: str
    """Expected checksum of the file"""


@dataclass(frozen=True)
class FolderDownload:
    """Input that is a set of files to download"""

    url: str
    """URL of the folder"""

    checksums: Path
    """File with one `<sha256>  <path relative to url>` line per available file"""


@dataclass(frozen=True)
class InputsConfig:
    """Input data"""

    wmo_2022: LocalInput | FileDownload
    """Spreadsheet with the WMO (2022) mixing ratios"""

    historical_concentrations: LocalInput | FolderDownload
    """CMIP7 historical concentrations"""

    historical_interim: LocalInput | FileDownload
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

    inputs: InputsConfig
    """Input data"""

    @property
    def bundle(self) -> Path:
        """Output folder of the run"""
        return self.run.output_root / self.run.id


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

    _check_keys(raw, {f.name for f in fields(Config)}, "top level")
    _check_keys(raw["inputs"], {f.name for f in fields(InputsConfig)}, "[inputs]")

    if not isinstance(raw["scenarios"], dict) or not raw["scenarios"]:
        msg = "[scenarios]: at least one scenario is needed"
        raise ConfigError(msg)

    config = Config(
        run=_build(RunConfig, raw["run"], "[run]"),
        esgf=_build(EsgfConfig, raw["esgf"], "[esgf]"),
        scenarios={k: _build(Scenario, v, f"[scenarios] {k}") for k, v in raw["scenarios"].items()},
        inputs=InputsConfig(
            wmo_2022=_build_input(raw["inputs"]["wmo_2022"], FileDownload, "[inputs.wmo_2022]"),
            historical_concentrations=_build_input(
                raw["inputs"]["historical_concentrations"], FolderDownload, "[inputs.historical_concentrations]"
            ),
            historical_interim=_build_input(
                raw["inputs"]["historical_interim"], FileDownload, "[inputs.historical_interim]"
            ),
        ),
    )
    if not config.run.id or Path(config.run.id).name != config.run.id:
        msg = f"[run]: id must be a plain folder name, not {config.run.id!r}"
        raise ConfigError(msg)

    return config


def _check_keys(table: Any, expected: set[str], where: str) -> None:
    """Check that a table has exactly the expected keys"""
    if not isinstance(table, dict):
        msg = f"{where}: expected a table, got {table!r}"
        raise ConfigError(msg)

    problems = []
    if missing := sorted(expected - set(table)):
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


def _build_input(table: Any, download_cls: type, where: str) -> Any:
    """Build an input, which is either local or a download"""
    if isinstance(table, dict) and "path" in table:
        return _build(LocalInput, table, where)

    if isinstance(table, dict) and "url" not in table:
        msg = f"{where}: needs either a path (local data) or a url (download)"
        raise ConfigError(msg)

    return _build(download_cls, table, where)
