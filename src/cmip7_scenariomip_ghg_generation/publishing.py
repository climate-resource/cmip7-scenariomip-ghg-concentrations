"""
Publishing a run on Zenodo

These are separate steps after `generate`, so that `generate` never needs a Zenodo token:

1. `reserve_doi`: reserve the DOI of the next Zenodo version.
   The DOI is written in every file, so it goes in the configuration ([esgf] doi) before generating.
2. `check_release`: check that the generated files are complete and carry the right DOI and version.
3. `create_bundle`: create the Zenodo-ready bundle: tar files of the code, MAGICC, the local inputs and the results,
   the Zenodo metadata (`zenodo.json`) and the README for the Zenodo page.
4. `upload`: upload the bundle to the draft of the new version on Zenodo. It is only published if asked.

The upload of the files to ESGF is not part of this: see "Uploading to NERSC" in README.md.

Ported from the original workflow:

- `prefect_tasks/zenodo.py`: `get_doi` (now `reserve_doi`) and `write_zenodo_json` (now part of `create_bundle`)
- `scripts/create-latest-set-of-concentration-files.sh`: the check of the number of files (now `check_release`)
- `scripts/create-zenodo-ready-bundle.py` (now `create_bundle`)
- `scripts/upload-to-zenodo.py` (now `upload`)
- the copy of the code and inputs into the output folder of the run, in `main_flow.py` (now part of `create_bundle`)
"""

from __future__ import annotations

import copy
import itertools
import json
import logging
import os
import shutil
import subprocess
import tarfile
from collections import defaultdict
from collections.abc import Callable
from dataclasses import dataclass, field, fields
from functools import partial
from pathlib import Path
from typing import Any

import netCDF4
from openscm_zenodo.zenodo import ZenodoDomain, ZenodoInteractor, get_reserved_doi

from cmip7_scenariomip_ghg_generation import equivalent_species, wmo_2022
from cmip7_scenariomip_ghg_generation.config import REPO_ROOT, Config, LocalInput, PublishingConfig, load_config
from cmip7_scenariomip_ghg_generation.esgf_files import LAST_SCENARIO_YEAR, get_source_ids
from cmip7_scenariomip_ghg_generation.generate import esgf_ready_dir, get_references
from cmip7_scenariomip_ghg_generation.references import ReferenceInfo

LOGGER = logging.getLogger(__name__)

PLACEHOLDER_DOI = "no-zenodo-token"
"""
DOI to use in [esgf] doi when no DOI has been reserved

The original workflow used it when there was no Zenodo token. Files with it can't be published.
"""

ZENODO_DOI_PREFIX = "10.5281/zenodo."
"""Prefix of Zenodo DOIs. The rest of the DOI is the ID of the Zenodo record (deposition)"""

ZENODO_TOKEN_VARIABLE = "ZENODO_TOKEN"  # noqa: S105 (the name of the variable, not a token)
"""Environment variable with the Zenodo token"""

ZENODO_METADATA_FILE = "zenodo.json"
"""Name of the Zenodo metadata file in the bundle"""

RESERVED_DOI_FILE = "reserved-zenodo-doi.txt"
"""File in the bundle with the ID of the Zenodo draft to upload to. It is not uploaded"""

NOT_BUNDLED_ANYWHERE = ("DS_Store",)
"""Files and folders whose name contains one of these are never bundled"""

NOT_BUNDLED_FROM_MAGICC = ("cmip7-ghgs", "openscm-runner")
"""Files and folders in the MAGICC folder whose name contains one of these are not bundled (as in the original)"""

FILES_ALSO_OUTSIDE_THE_CODE_ARCHIVE = ("pixi.lock", "pyproject.toml")
"""Files of the repository that are also put next to the tar files, so they can be seen on the Zenodo page"""


class PublishingError(RuntimeError):
    """Raised when a publishing step can't go ahead"""


# ---------------------------------------------------------------------------------------------------------------------
# Reserve the DOI
# ---------------------------------------------------------------------------------------------------------------------


def reserve_doi(config_file: Path) -> str:
    """
    Reserve the DOI of the next Zenodo version

    This creates the draft of the next version on Zenodo if there is none, otherwise it uses the existing draft.
    The draft's metadata is copied from the latest version (without the version, set when uploading).
    Nothing is published.

    Parameters
    ----------
    config_file
        Configuration file

    Returns
    -------
    :
        Reserved DOI, to put in [esgf] doi before generating
    """
    publishing = _publishing(load_config(config_file))
    zenodo = _zenodo_interactor(publishing)

    latest_deposition_id = zenodo.get_latest_deposition_id(any_deposition_id=publishing.zenodo_any_deposition_id)
    # Creates the draft if there is none
    draft_deposition_id = zenodo.get_draft_deposition_id(latest_deposition_id=latest_deposition_id)

    metadata = zenodo.get_metadata(latest_deposition_id, user_controlled_only=True)
    metadata["metadata"].pop("version", None)
    response = zenodo.update_metadata(deposition_id=draft_deposition_id, metadata=metadata)

    return get_reserved_doi(response)


# ---------------------------------------------------------------------------------------------------------------------
# Check the generated files
# ---------------------------------------------------------------------------------------------------------------------


@dataclass
class ReleaseCheck:
    """Result of `check_release`"""

    n_files: int
    """Number of files found"""

    problems: list[str] = field(default_factory=list)
    """Problems: the files can't be released"""

    notes: list[str] = field(default_factory=list)
    """Things to know, that don't stop a release"""


@dataclass(frozen=True)
class _FileInfo:
    """What we need to know about an ESGF-ready file"""

    path: Path
    gas: str
    source_id: str
    grid_label: str
    frequency: str
    first_year: int
    last_year: int


def check_release(config_file: Path, validate: bool = False) -> ReleaseCheck:
    """
    Check that the ESGF-ready files of a run are complete and ready to be released

    Checks that

    - there are files for all published gases (all gases in the configuration, except
      `wmo_2022.GASES_WITHOUT_HISTORY`, which are only used for the equivalent species) and all source IDs
    - every gas has the same files (same scenarios, grids, frequencies and time ranges)
    - the time ranges of each gas, scenario, grid and frequency start in [esgf] files_start_year,
      have no gaps, and the scenario's source ID ends in `LAST_SCENARIO_YEAR`, with the extension after that
    - all files carry the DOI and version in the configuration, and the DOI is not `PLACEHOLDER_DOI`

    The original workflow only checked the number of files (8050: 46 gases, 7 scenarios,
    5 combinations of grid and frequency, 5 time ranges), which is what these checks give for v1.1.0.

    Parameters
    ----------
    config_file
        Configuration file

    validate
        Also validate the files with input4MIPs-validation.
        This is slow, which is why the original workflow had it turned off
        ("very slow hence waste of time. Probably move into another step at some point
        (and just validate the entire written tree at once).").

    Returns
    -------
    :
        Result of the checks
    """
    config = load_config(config_file)
    root = esgf_ready_dir(config)
    if not root.exists():
        msg = f"{root} does not exist. Run `pixi run generate` first."
        raise FileNotFoundError(msg)

    paths = sorted(root.rglob("*.nc"))
    result = ReleaseCheck(n_files=len(paths))
    infos = []
    for path in paths:
        try:
            infos.append(_parse_file_name(path))
        except ValueError as exc:
            result.problems.append(str(exc))

    _check_gases_and_source_ids(infos, config, result)
    _check_same_files_for_all_gases(infos, result)
    _check_time_ranges(infos, config, result)
    _check_metadata(paths, config, result)

    versions = sorted({path.parent.name for path in paths})
    if len(versions) > 1:
        result.notes.append(
            f"The files are in {len(versions)} version folders ({', '.join(versions)}): "
            "the version folder is the date on which each file was written"
        )

    if validate:
        _validate(root, config, result)

    return result


def _parse_file_name(path: Path) -> _FileInfo:
    """Get the information in an ESGF-ready file's name"""
    # e.g. co2_input4MIPs_GHGConcentrations_ScenarioMIP_CR-vl-1-1-0_gm_202201-210012.nc
    parts = path.stem.split("_")
    if len(parts) != 7:  # noqa: PLR2004
        msg = f"Unexpected file name: {path.name}"
        raise ValueError(msg)

    gas, _, _, _, source_id, grid_label, time_range = parts
    start, end = time_range.split("-")

    return _FileInfo(
        path=path,
        gas=gas,
        source_id=source_id,
        grid_label=grid_label,
        frequency="yr" if len(start) == 4 else "mon",  # noqa: PLR2004
        first_year=int(start[:4]),
        last_year=int(end[:4]),
    )


def _published_gases(config: Config) -> list[str]:
    """Gases that have ESGF-ready files"""
    return [gas for gas in config.run.gases if gas not in wmo_2022.GASES_WITHOUT_HISTORY]


def _scenario_by_source_id(config: Config) -> dict[str, tuple[str, bool]]:
    """Scenario of each source ID, and whether the source ID is the scenario's extension"""
    out = {}
    for scenario in config.scenarios:
        source_id, source_id_extension = get_source_ids(scenario, config.esgf)
        out[source_id] = (scenario, False)
        out[source_id_extension] = (scenario, True)

    return out


def _check_gases_and_source_ids(infos: list[_FileInfo], config: Config, result: ReleaseCheck) -> None:
    """Check that there are files for all gases and source IDs, and no others"""
    for what, expected, found in (
        ("gases", set(_published_gases(config)), {info.gas for info in infos}),
        ("source IDs", set(_scenario_by_source_id(config)), {info.source_id for info in infos}),
    ):
        if missing := sorted(expected - found):
            result.problems.append(f"No files for these {what}: {', '.join(missing)}")
        if unexpected := sorted(found - expected):
            result.problems.append(f"Files for unexpected {what}: {', '.join(unexpected)}")


def _check_same_files_for_all_gases(infos: list[_FileInfo], result: ReleaseCheck) -> None:
    """Check that all gases have the same files"""
    by_gas = defaultdict(set)
    for info in infos:
        by_gas[info.gas].add((info.source_id, info.grid_label, info.frequency, info.first_year, info.last_year))

    if not by_gas:
        return

    # Compare with the gas with the most files
    reference_gas = max(by_gas, key=lambda gas: len(by_gas[gas]))
    for gas, files in by_gas.items():
        if missing := sorted(by_gas[reference_gas] - files):
            result.problems.append(f"{gas}: {len(missing)} files fewer than {reference_gas}, e.g. {missing[0]}")


def _check_time_ranges(infos: list[_FileInfo], config: Config, result: ReleaseCheck) -> None:
    """Check that the time ranges start in the right year, have no gaps, and are split at the right year"""
    scenario_by_source_id = _scenario_by_source_id(config)
    groups = defaultdict(list)
    for info in infos:
        if info.source_id in scenario_by_source_id:
            scenario, _ = scenario_by_source_id[info.source_id]
            groups[(info.gas, scenario, info.grid_label, info.frequency)].append(info)

    for (gas, scenario, grid_label, frequency), group in sorted(groups.items()):
        where = f"{gas} {scenario} {grid_label} {frequency}"
        group = sorted(group, key=lambda info: info.first_year)  # noqa: PLW2901
        if group[0].first_year != config.esgf.files_start_year:
            result.problems.append(
                f"{where}: starts in {group[0].first_year}, expected {config.esgf.files_start_year} "
                "([esgf] files_start_year)"
            )

        for previous, current in itertools.pairwise(group):
            if current.first_year != previous.last_year + 1:
                result.problems.append(f"{where}: gap or overlap between {previous.path.name} and {current.path.name}")

        for info in group:
            _, is_extension = scenario_by_source_id[info.source_id]
            if is_extension != (info.first_year > LAST_SCENARIO_YEAR):
                result.problems.append(f"{where}: {info.path.name} has the wrong source ID for its years")


def _check_metadata(paths: list[Path], config: Config, result: ReleaseCheck) -> None:
    """Check that all files carry the DOI and version of the configuration"""
    if config.esgf.doi == PLACEHOLDER_DOI:
        result.problems.append(
            f"[esgf] doi is the placeholder {PLACEHOLDER_DOI!r}: "
            "reserve a DOI with `pixi run reserve-doi`, put it in the configuration and generate again"
        )

    for attribute, expected in (("doi", config.esgf.doi), ("source_version", config.esgf.version)):
        found = _read_attribute(paths, attribute)
        if wrong := {value: n for value, n in found.items() if value != expected}:
            result.problems.append(f"Files with {attribute} other than {expected!r} (value: number of files): {wrong}")


def _read_attribute(paths: list[Path], attribute: str) -> dict[str, int]:
    """Count the values of a global attribute in files"""
    counts: dict[str, int] = defaultdict(int)
    for path in paths:
        with netCDF4.Dataset(path) as ds:
            counts[str(ds.getncattr(attribute)) if attribute in ds.ncattrs() else "(missing)"] += 1

    return dict(counts)


def _validate(root: Path, config: Config, result: ReleaseCheck) -> None:
    """Validate the files with input4MIPs-validation (the settings are those of the original workflow)"""
    from input4mips_validation.cli import validate_tree
    from input4mips_validation.inference.from_data import BoundsInfo, FrequencyMetadataKeys
    from input4mips_validation.xarray_helpers.variables import XRVariableHelper

    try:
        validate_tree(
            tree_root=root,
            cv_source=config.esgf.input4mips_cvs_source,
            xr_variable_processor=XRVariableHelper(
                bounds_coord_indicators=("bounds", "bnds"),
                climatology_bounds_coord_indicators=("climatology",),
            ),
            frequency_metadata_keys=FrequencyMetadataKeys(
                frequency_metadata_key="frequency",
                no_time_axis_frequency="fx",
            ),
            bounds_info=BoundsInfo(
                time_bounds="time_bnds",
                bounds_dim="bnds",
                bounds_dim_lower_val=0,
                bounds_dim_upper_val=1,
            ),
            time_dimension="time",
            rglob_input="**/*.nc",
            allow_cf_checker_warnings=False,
            output_html=None,
        )
    except Exception as exc:
        result.problems.append(f"Validation with input4MIPs-validation failed: {exc}")


# ---------------------------------------------------------------------------------------------------------------------
# Create the Zenodo-ready bundle
# ---------------------------------------------------------------------------------------------------------------------


def create_bundle(config_file: Path, allow_uncommitted: bool = False) -> Path:
    """
    Create the Zenodo-ready bundle of a run

    The bundle, in `<[publishing] bundle_root>/<run id>`, contains

    - `zenodo.json`: the Zenodo metadata, with the version and the related identifiers (references) filled in
    - `README.md`: the text for the Zenodo page, with a script to download and extract everything
    - `code.tar.gz`: the repository at the current commit (`git archive`)
    - `pixi.lock`, `pyproject.toml` and `config.toml` (the run's configuration), so they can be seen on Zenodo
    - tar files of the MAGICC folder, of MAGICC's output, of the inputs that are local (`path` in the configuration),
      of the run's intermediate data (one per gas) and of the ESGF-ready files.
      Downloaded inputs (`url` in the configuration) are not included: they are available at their URL
      (the original workflow left out the historical concentrations and Western et al. (2024) because
      they are "Backed by DOI"). They are listed in the README.
    - `reserved-zenodo-doi.txt`: the ID of the Zenodo draft, from the files' DOI (not uploaded)

    The paths in the tar files are relative to the repository, so extracting everything in one folder
    gives the layout of the repository, and the run can be repeated with the same configuration.

    Parameters
    ----------
    config_file
        Configuration file

    allow_uncommitted
        Create the bundle even if the repository has uncommitted changes
        (they are not in `code.tar.gz`). Only to try things out, never for a release.

    Returns
    -------
    :
        Folder of the bundle
    """
    config = load_config(config_file)
    publishing = _publishing(config)
    zenodo_bundle = config.zenodo_bundle
    if zenodo_bundle.exists():
        msg = f"{zenodo_bundle} already exists. Delete it first."
        raise FileExistsError(msg)

    esgf_ready = esgf_ready_dir(config)
    if not esgf_ready.exists():
        msg = f"{esgf_ready} does not exist. Run `pixi run generate` first."
        raise FileNotFoundError(msg)

    commit, uncommitted = _git_state()
    if uncommitted:
        if not allow_uncommitted:
            msg = "The repository has uncommitted changes, which would not be in the bundle. Commit them first."
            raise PublishingError(msg)

        LOGGER.warning("The repository has uncommitted changes, which are not in the bundle")

    draft_deposition_id, version = get_draft_deposition_id_and_version(esgf_ready)
    if version != config.esgf.version:
        msg = f"The files have version {version}, the configuration {config.esgf.version}"
        raise PublishingError(msg)

    zenodo_bundle.mkdir(parents=True)
    LOGGER.info("Creating %s", zenodo_bundle)

    metadata = _zenodo_metadata(config, publishing)
    with open(zenodo_bundle / ZENODO_METADATA_FILE, "w") as fh:
        json.dump(metadata, fh, indent=4, sort_keys=True)
        fh.write("\n")

    bundled = [Path(ZENODO_METADATA_FILE)]
    for name in FILES_ALSO_OUTSIDE_THE_CODE_ARCHIVE:
        shutil.copy2(REPO_ROOT / name, zenodo_bundle / name)
        bundled.append(Path(name))

    shutil.copy2(config.bundle / "config.toml", zenodo_bundle / "config.toml")
    bundled.append(Path("config.toml"))

    LOGGER.info("Bundling the code (commit %s)", commit)
    _git("archive", "--format=tar.gz", f"--output={zenodo_bundle / 'code.tar.gz'}", "HEAD")
    bundled.append(Path("code.tar.gz"))

    not_bundled_anywhere = partial(_name_contains, parts=NOT_BUNDLED_ANYWHERE)
    # The folder of the MAGICC executable, i.e. <folder>/bin/magicc
    for folder, filters in (
        (
            config.magicc.executable.parents[1],
            [not_bundled_anywhere, partial(_name_contains, parts=NOT_BUNDLED_FROM_MAGICC)],
        ),
        (config.inputs.magicc_output.path, [not_bundled_anywhere]),
    ):
        base, relative = _split_at_repo(folder)
        bundled.extend(create_level_aware_tar(base, relative, zenodo_bundle, bundle_at_level=0, filters=filters))

    for name, source in _local_inputs(config).items():
        LOGGER.info("Bundling input %s", name)
        bundled.append(_tar_path(source.path, zenodo_bundle, f"inputs--{name}", [not_bundled_anywhere]))

    # One tar file per gas for the intermediate data, one for the ESGF-ready files (as in the original)
    # Paths relative to the repository, or to the folder of `output_root` if the run is somewhere else
    base = REPO_ROOT if config.bundle.is_relative_to(REPO_ROOT) else config.run.output_root.parent
    for folder in (config.bundle / "data" / "interim", config.bundle / "data" / "processed"):
        relative = folder.relative_to(base)
        bundled.extend(
            create_level_aware_tar(base, relative, zenodo_bundle, bundle_at_level=1, filters=[not_bundled_anywhere])
        )

    with open(zenodo_bundle / RESERVED_DOI_FILE, "w") as fh:
        fh.write(draft_deposition_id)

    readme = write_zenodo_readme(
        out_path=zenodo_bundle / "README.md",
        version=version,
        zenodo_record_id=draft_deposition_id,
        zenodo_bundle_files=[*bundled, Path("README.md")],
        config=config,
        commit=commit,
        repository=metadata["metadata"].get("custom", {}).get("code:codeRepository", ""),
    )
    LOGGER.info("Wrote %s", readme)

    return zenodo_bundle


def get_draft_deposition_id_and_version(esgf_ready_files_root: Path) -> tuple[str, str]:
    """
    Get the ID of the Zenodo draft and the version from the files' metadata

    Parameters
    ----------
    esgf_ready_files_root
        Folder with the ESGF-ready files

    Returns
    -------
    :
        ID of the Zenodo draft (the DOI without `ZENODO_DOI_PREFIX`), and version

    Raises
    ------
    PublishingError
        The files have more than one DOI or version
    """
    paths = sorted(esgf_ready_files_root.rglob("*.nc"))
    dois = _read_attribute(paths, "doi")
    if len(dois) != 1:
        msg = f"More than one DOI in the files (DOI: number of files): {dois}"
        raise PublishingError(msg)

    versions = _read_attribute(paths, "source_version")
    if len(versions) != 1:
        msg = f"More than one version in the files (version: number of files): {versions}"
        raise PublishingError(msg)

    doi = next(iter(dois))
    if doi == PLACEHOLDER_DOI:
        LOGGER.warning("The files have the placeholder DOI %r, they can't be published", PLACEHOLDER_DOI)

    return doi.replace(ZENODO_DOI_PREFIX, ""), next(iter(versions))


def _zenodo_metadata(config: Config, publishing: PublishingConfig) -> dict[str, Any]:
    """Read the Zenodo metadata, and fill in the version and the related identifiers"""
    with open(publishing.zenodo_metadata) as fh:
        metadata = json.load(fh)

    metadata["metadata"]["version"] = config.esgf.version

    return add_references_to_zenodo_metadata(metadata, _all_references(config))


def _all_references(config: Config) -> list[ReferenceInfo]:
    """All references of all gases and scenarios of a run, including those of the extensions"""
    out = []
    for gas in config.run.gases:
        if gas in equivalent_species.GASES:
            # They use their reference gas' references
            continue

        for scenario in config.scenarios:
            references, references_extension = get_references(gas, scenario, config)
            out.extend(r for r in (*references, *references_extension) if r not in out)

    return out


def add_references_to_zenodo_metadata(metadata: dict[str, Any], references: list[ReferenceInfo]) -> dict[str, Any]:
    """
    Add references to the zenodo metadata, as related identifiers

    As in the original workflow, the related identifiers in the input metadata are replaced,
    and each reference is "isDerivedFrom", with its DOI if it has one, otherwise its URL.

    Parameters
    ----------
    metadata
        Metadata to add to

    References
    ----------
        References to add

    Returns
    -------
    :
        Zenodo metadata with reference links added
    """
    metadata_out = copy.deepcopy(metadata)
    metadata_out["metadata"]["related_identifiers"] = []
    # The original workflow grouped the references by URL, DOI and resource type, which sorts them
    for reference in sorted(references, key=lambda r: (r.url, r.doi or "", r.resource_type)):
        if reference.doi is None:
            related_id = {"identifier": reference.url, "scheme": "url"}
        else:
            related_id = {"identifier": reference.doi, "scheme": "doi"}

        related_id["relation"] = "isDerivedFrom"
        related_id["resource_type"] = reference.resource_type

        if related_id not in metadata_out["metadata"]["related_identifiers"]:
            metadata_out["metadata"]["related_identifiers"].append(related_id)

    return metadata_out


def _local_inputs(config: Config) -> dict[str, LocalInput]:
    """Get the inputs that are local, except MAGICC's output (bundled separately)"""
    return {
        f.name: getattr(config.inputs, f.name)
        for f in fields(config.inputs)
        if isinstance(getattr(config.inputs, f.name), LocalInput) and f.name != "magicc_output"
    }


def _git_state() -> tuple[str, bool]:
    """Get the current commit, and whether there are uncommitted changes to tracked files"""
    return _git("rev-parse", "HEAD"), bool(_git("status", "--porcelain", "--untracked-files=no"))


def _git(*args: str) -> str:
    """Run git in the repository, and return its output"""
    return subprocess.run(
        ["git", *args],  # noqa: S603, S607 (git, with arguments from this module)
        cwd=REPO_ROOT,
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


def _split_at_repo(path: Path) -> tuple[Path, Path]:
    """
    Split a path into a base folder and a path relative to it

    The base is the repository if the path is in it, so that paths in the tar files are relative to the repository.
    """
    if path.is_relative_to(REPO_ROOT):
        return REPO_ROOT, path.relative_to(REPO_ROOT)

    return path.parent, Path(path.name)


def _name_contains(path: Path, parts: tuple[str, ...]) -> bool:
    """Whether a file or folder's name contains any of `parts`"""
    return any(part in path.name for part in parts)


def _tar_filter(tarinfo: tarfile.TarInfo, filters: list[Callable[[Path], bool]]) -> tarfile.TarInfo | None:
    """Filter for `tarfile.TarFile.add`: leave out what any of the filters return `True` for"""
    if any(f(Path(tarinfo.name)) for f in filters):
        LOGGER.debug("Not bundling %s", tarinfo.name)
        return None

    return tarinfo


def _tar_path(path: Path, zenodo_bundle_path: Path, tar_id: str, filters: list[Callable[[Path], bool]]) -> Path:
    """Put a file or folder in a tar file, with its path relative to the repository if it is in it"""
    base, relative = _split_at_repo(path)
    tar_path = zenodo_bundle_path / f"{tar_id}.tar.gz"
    with tarfile.open(tar_path, "w:gz") as tar:
        tar.add(base / relative, arcname=relative, recursive=True, filter=partial(_tar_filter, filters=filters))

    return tar_path.relative_to(zenodo_bundle_path)


def create_tar_file(
    original_bundle_path: Path,
    current_level_path_rel_to_original_bundle_path: Path,
    zenodo_bundle_path: Path,
    filters: list[Callable[[Path], bool]],
    files_only: bool = False,
) -> Path:
    """
    Put the content of a folder in a tar file

    The tar file is named after the folder's path, with `--` between its parts,
    e.g. `data--interim--ccl4.tar.gz` for `data/interim/ccl4`.

    Parameters
    ----------
    original_bundle_path
        Folder relative to which the paths in the tar file are written

    current_level_path_rel_to_original_bundle_path
        Folder to put in the tar file, relative to `original_bundle_path`

    zenodo_bundle_path
        Folder in which to write the tar file

    filters
        Files and folders for which any filter returns `True` are left out

    files_only
        Only include the files in the folder, not its sub-folders

    Returns
    -------
    :
        Path of the tar file, relative to `zenodo_bundle_path`
    """
    tar_id = "--".join(current_level_path_rel_to_original_bundle_path.parts)
    tar_path = zenodo_bundle_path / f"{tar_id}.tar.gz"
    LOGGER.info("Writing %s", tar_path.name)
    with tarfile.open(tar_path, "w:gz") as tar:
        for file_to_keep_candidate in sorted(
            (original_bundle_path / current_level_path_rel_to_original_bundle_path).iterdir()
        ):
            if files_only and not file_to_keep_candidate.is_file():
                continue

            if any(f(file_to_keep_candidate) for f in filters):
                LOGGER.debug("Not bundling %s", file_to_keep_candidate)
                continue

            tar.add(
                file_to_keep_candidate,
                arcname=file_to_keep_candidate.relative_to(original_bundle_path),
                recursive=True,
                filter=partial(_tar_filter, filters=filters),
            )

    return tar_path.relative_to(zenodo_bundle_path)


def create_level_aware_tar(  # noqa: PLR0913
    original_bundle_path: Path,
    current_level_path_rel_to_original_bundle_path: Path,
    zenodo_bundle_path: Path,
    bundle_at_level: int,
    filters: list[Callable[[Path], bool]],
    current_level: int = 0,
) -> list[Path]:
    """
    Put a folder in one or more tar files, depending on the level at which to bundle

    For example, `bundle_at_level=0` puts the whole folder in a single file,
    `bundle_at_level=1` puts each sub-folder in its own file (and the files directly in the folder in another),
    `bundle_at_level=2` does the same for each sub-sub-folder.

    Parameters
    ----------
    original_bundle_path
        Folder relative to which the paths in the tar files are written

    current_level_path_rel_to_original_bundle_path
        Folder to bundle, relative to `original_bundle_path`

    zenodo_bundle_path
        Folder in which to write the tar files

    bundle_at_level
        Level at which to bundle

    filters
        Files and folders for which any filter returns `True` are left out

    current_level
        Level of `current_level_path_rel_to_original_bundle_path` (used when recursing)

    Returns
    -------
    :
        Paths of the tar files, relative to `zenodo_bundle_path`
    """
    if bundle_at_level == current_level:
        tar_path = create_tar_file(
            original_bundle_path=original_bundle_path,
            current_level_path_rel_to_original_bundle_path=current_level_path_rel_to_original_bundle_path,
            zenodo_bundle_path=zenodo_bundle_path,
            filters=filters,
        )

        return [tar_path]

    tar_paths = []
    level_files = []
    for level_component in sorted((original_bundle_path / current_level_path_rel_to_original_bundle_path).iterdir()):
        if any(f(level_component) for f in filters):
            LOGGER.debug("Not bundling %s", level_component)
            continue

        if level_component.is_dir():
            tar_paths.extend(
                create_level_aware_tar(
                    original_bundle_path=original_bundle_path,
                    current_level_path_rel_to_original_bundle_path=level_component.relative_to(original_bundle_path),
                    zenodo_bundle_path=zenodo_bundle_path,
                    current_level=current_level + 1,
                    bundle_at_level=bundle_at_level,
                    filters=filters,
                )
            )

        else:
            level_files.append(level_component)

    if level_files:
        tar_path = create_tar_file(
            original_bundle_path=original_bundle_path,
            current_level_path_rel_to_original_bundle_path=current_level_path_rel_to_original_bundle_path,
            zenodo_bundle_path=zenodo_bundle_path,
            filters=filters,
            files_only=True,
        )
        tar_paths.append(tar_path)

    return tar_paths


def write_zenodo_readme(  # noqa: PLR0913
    out_path: Path,
    version: str,
    zenodo_record_id: str,
    zenodo_bundle_files: list[Path],
    config: Config,
    commit: str,
    repository: str,
) -> Path:
    """
    Write README for the zenodo page

    Parameters
    ----------
    out_path
        Output path to write the README

    version
        Version to put in the README

    zenodo_record_id
        The record ID of the zenodo upload in which this README will appear

    zenodo_bundle_files
        Files that are included in the zenodo bundle

    config
        Configuration of the run

    commit
        Commit of the code

    repository
        URL of the code repository

    Returns
    -------
    :
        Written path
    """
    zenodo_bundle_files_formatted = "\n        ".join(f'"{f.name}",' for f in zenodo_bundle_files)
    downloaded_inputs = "\n".join(
        f"- `{f.name}`: {getattr(config.inputs, f.name).url}"
        for f in fields(config.inputs)
        if not isinstance(getattr(config.inputs, f.name), LocalInput)
    )
    readme_content = f'''# CMIP7 ScenarioMIP GHG Concentrations

This archive contains the workflow and outputs
used to create the CMIP7 ScenarioMIP GHG concentrations version {version}.

To reproduce the results, please follow the steps below.

## Download data

Download all the data files you need using the script below

```python
"""
Get files from zenodo and extract them
"""

import importlib.util
import tarfile
from pathlib import Path

# If you don't have pooch already, get it with `pip install pooch`
# (we recommend using a a virtual environment
# rather than installing globally, but ultimately it's up to you).
import pooch

# If you want progress bars, `pip install tqdm`
has_tqdm = importlib.util.find_spec("tqdm")


def main():
    record_id = "{zenodo_record_id}"
    out_path = Path(record_id)

    for file in [
        {zenodo_bundle_files_formatted}
    ]:
        downloaded = pooch.retrieve(
            f"https://zenodo.org/records/{{record_id}}/files/{{file}}?download=1",
            fname=file,
            path=out_path,
            progressbar=has_tqdm is not None,
        )

        downloaded = out_path / file
        if file.endswith(".tar.gz"):
            with tarfile.open(downloaded, "r:gz") as tar:
                tar.extractall(path=out_path)

    print(f"The downloaded data is available in {{out_path}}")


if __name__ == "__main__":
    main()
```

## Contents

- `code.tar.gz`: the code, at commit {commit} of {repository}
- `config.toml`: the configuration of the run
- the other tar files: MAGICC and its output, the inputs that are not downloaded by the workflow,
  the intermediate data (one file per gas) and the ESGF-ready files

These inputs are not in this archive, the workflow downloads them:

{downloaded_inputs}

## Run the workflow

Move into the directory in which the data files were downloaded and extracted.
Install [pixi](https://pixi.sh), then

1. in `config.toml`, change `[run] id` (the results of this archive are in the folder of the original id)
2. run `pixi run generate config.toml`
3. compare with the results of this archive:
   `pixi run test-against-baseline --run <new id> --baseline {config.run.output_root.name}/{config.run.id}`

The MAGICC step (`pixi run run-magicc config.toml`) does not need to be repeated: its output is in this archive.

The new files will not be identical to the ones in this archive,
because each file has the time at which it was written in its metadata,
although the data within them should be.
'''

    with open(out_path, "w") as fh:
        fh.write(readme_content)

    return out_path


# ---------------------------------------------------------------------------------------------------------------------
# Upload
# ---------------------------------------------------------------------------------------------------------------------


NEXT_STEPS_AFTER_UPLOAD = (
    "update affiliations (can't have multiple from zenodo.json)",
    "update grants (can't upload from zenodo.json)",
)
"""What still has to be done by hand on the Zenodo page after uploading"""


def upload(config_file: Path, publish: bool = False) -> str:
    """
    Upload the Zenodo-ready bundle of a run to its Zenodo draft

    All files already in the draft are removed first. The draft is only published if `publish` is `True`.

    Parameters
    ----------
    config_file
        Configuration file

    publish
        Publish the draft after uploading. This can't be undone.

    Returns
    -------
    :
        URL of the draft, or of the published record
    """
    config = load_config(config_file)
    publishing = _publishing(config)
    zenodo_bundle = config.zenodo_bundle
    if not zenodo_bundle.exists():
        msg = f"{zenodo_bundle} does not exist. Run `pixi run bundle` first."
        raise FileNotFoundError(msg)

    with open(zenodo_bundle / ZENODO_METADATA_FILE) as fh:
        metadata = json.load(fh)

    draft_deposition_id = (zenodo_bundle / RESERVED_DOI_FILE).read_text().strip()
    if draft_deposition_id == PLACEHOLDER_DOI:
        msg = "The files have the placeholder DOI, they can't be uploaded. Reserve a DOI and generate again."
        raise PublishingError(msg)

    zenodo = _zenodo_interactor(publishing)
    zenodo.update_metadata(deposition_id=draft_deposition_id, metadata=metadata)
    zenodo.remove_all_files(deposition_id=draft_deposition_id)

    bucket_url = zenodo.get_bucket_url(deposition_id=draft_deposition_id)
    for file in sorted(zenodo_bundle.iterdir()):
        if file.name == RESERVED_DOI_FILE:
            LOGGER.info("Not uploading %s", file.name)
            continue

        zenodo.upload_file_to_bucket_url(file, bucket_url=bucket_url)

    domain = ZenodoDomain[publishing.zenodo_domain].value
    if publish:
        zenodo.publish(deposition_id=draft_deposition_id)
        return f"{domain}/records/{draft_deposition_id}"

    return f"{domain}/uploads/{draft_deposition_id}"


# ---------------------------------------------------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------------------------------------------------


def _publishing(config: Config) -> PublishingConfig:
    """Get the publishing settings, which configurations of old runs don't have"""
    if config.publishing is None:
        msg = "The configuration has no [publishing] table, see configs/ for an example"
        raise PublishingError(msg)

    return config.publishing


def _zenodo_interactor(publishing: PublishingConfig) -> ZenodoInteractor:
    """Connect to Zenodo, with the token in the environment variable `ZENODO_TOKEN_VARIABLE`"""
    try:
        token = os.environ[ZENODO_TOKEN_VARIABLE]
    except KeyError as exc:
        msg = f"Set the environment variable {ZENODO_TOKEN_VARIABLE} to your Zenodo token"
        raise PublishingError(msg) from exc

    return ZenodoInteractor(token=token, zenodo_domain=ZenodoDomain[publishing.zenodo_domain].value)
