"""
Check that runs produce exactly the same ESGF-ready files as a baseline run

Used during reformatting of code now, but useful for future
integration checks

    # A run against the default baseline (baseline-cmip7-1.1.0)
    pixi run pytest tests/test_against_baseline.py --run my-latest-run

    # Only some gases
    pixi run pytest tests/test_against_baseline.py --run my-latest-run --gas ccl4 --gas cfc11

The check is strict: every data value must be bit-for-bit identical,
the same files must exist,
and coordinates and metadata must be identical
(except the attributes in `diff_tools.DEFAULT_IGNORED_ATTRS`, which change on every run).

To look into a failure, use `diffs/diff_tools.py` in a notebook
(`compare_bundles`, then `print_verdict`, `summarise` and `plot_gas_differences`).
"""

from __future__ import annotations

from functools import cache
from pathlib import Path

import diff_tools as dt
import pandas as pd
import pytest
import xarray as xr

from cmip7_scenariomip_ghg_generation.config import interim_dir
from cmip7_scenariomip_ghg_generation.one_box import GASES_FOR_COMPARISON_WITH_MAGICC

UNPUBLISHED_GASES = ("halon1202",)
"""Gases without ESGF-ready files, so only their intermediate results are checked"""

INTERIM_FILES = {
    "halon1202": {
        "annual-mean.feather": "annual-means/single-concentration-projection_halon1202_annual-mean.feather",
        "monthly-mean.nc": "monthly-means/single-concentration-projection_halon1202_monthly-mean.nc",
        "inverse-emissions.feather": (
            "inverse-emissions/single-concentration-projection_halon1202_inverse-emissions.feather"
        ),
    },
    # Only for comparison with MAGICC, so not in the ESGF-ready files
    **{
        gas: {"one-box-annual-mean.feather": f"annual-means/one-box_{gas}_annual-mean.feather"}
        for gas in GASES_FOR_COMPARISON_WITH_MAGICC
    },
}
"""
Intermediate results that aren't in the ESGF-ready files, but are checked

For each gas: file in the run's interim folder, and the matching file in the baseline's interim folder.
"""


def resolve_bundle(run: str) -> Path:
    """
    Find a run's output folder from a run ID or a path

    Parameters
    ----------
    run
        Run ID (folder name in `output-bundles/`) or path

    Returns
    -------
    :
        Path to the folder

    Raises
    ------
    pytest.UsageError
        The folder does not exist
    """
    try:
        return dt.bundle_path(run)
    except FileNotFoundError as exc:
        raise pytest.UsageError(str(exc)) from exc


@cache
def gases_in(bundle: Path) -> frozenset[str]:
    """
    Get the gases with files in a bundle

    Parameters
    ----------
    bundle
        Bundle

    Returns
    -------
    :
        Gases
    """
    return frozenset(dt.parse_filename(name)["variable"] for name in dt.find_files(bundle))


def pytest_generate_tests(metafunc: pytest.Metafunc) -> None:
    """
    Create one test per published gas

    Parameters
    ----------
    metafunc
        Information about the test function being parametrised
    """
    if "gas" not in metafunc.fixturenames:
        return

    config = metafunc.config
    run = config.getoption("--run")
    argnames = ("gas", "gas_requested")
    if run is None:
        reason = "No run to check: pass --run <run-id or path>"
        metafunc.parametrize(argnames, [pytest.param(None, False, marks=pytest.mark.skip(reason=reason))])
        return

    run_dir = resolve_bundle(run)
    baseline_dir = resolve_bundle(config.getoption("--baseline"))
    requested = config.getoption("--gas")
    # By default, also check gases that are only in the run (they should not be there)
    gases = requested or sorted(gases_in(baseline_dir) | gases_in(run_dir))
    metafunc.parametrize(
        argnames, [pytest.param(gas, bool(requested), id=gas) for gas in gases if gas not in UNPUBLISHED_GASES]
    )


@pytest.fixture(scope="session")
def run_dir(request: pytest.FixtureRequest) -> Path:
    """Output folder of the run being checked"""
    return resolve_bundle(request.config.getoption("--run"))


@pytest.fixture(scope="session")
def baseline_dir(request: pytest.FixtureRequest) -> Path:
    """Baseline run's output folder"""
    return resolve_bundle(request.config.getoption("--baseline"))


def describe_problems(result: dt.ComparisonResult, run_name: str) -> list[str]:
    """
    Describe everything that is not identical

    Parameters
    ----------
    result
        Comparison of a run (A) with the baseline (B)

    run_name
        Name of the run, for the messages

    Returns
    -------
    :
        Lines describing the problems (empty if everything is identical)
    """
    lines = []
    files = result.files

    for label, names in (
        (f"only in {run_name}", result.only_in_a),
        (f"only in baseline {result.bundle_b.name}", result.only_in_b),
    ):
        if names:
            lines.append(f"{len(names)} files {label}:")
            lines.extend(f"  {n}" for n in names)

    not_identical = files[files["status"] != dt.STATUS_IDENTICAL] if not files.empty else files
    if not not_identical.empty:
        counts = ", ".join(f"{int((files['status'] == s).sum())} {s}" for s in dt.STATUSES)
        lines.append(f"Data: {len(not_identical)} of {len(files)} files not identical ({counts})")
        lines.append(f"Noise rule (for information only, any difference fails): {result.noise_rule.describe()}")
        lines.append("  status | max abs diff | max rel diff | max float32 steps | first year differing | file")
        for _, row in not_identical.iterrows():
            if row["status"] == dt.STATUS_STRUCTURE:
                lines.append(f"  {row['status']} | {row['structure_issues']} | {row['file']}")
            else:
                lines.append(
                    f"  {row['status']} | {row['max_abs_diff']:.3g} {row['units']} | {row['max_rel_diff']:.3g} | "
                    f"{row['max_float32_steps']:.3g} | {row['first_year_differ']:.0f} | {row['file']}"
                )

    attrs = result.attribute_differences
    if not attrs.empty:
        lines.append(
            f"Attributes: {len(attrs)} differences in {attrs['file'].nunique()} files "
            f"(ignoring {', '.join(result.ignored_attrs)})"
        )
        for (where, attribute), group in attrs.groupby(["where", "attribute"]):
            example = group.iloc[0]
            lines.append(
                f"  {where}.{attribute} ({len(group)} files), e.g. "
                f"{run_name}: {example['value_a'][:100]!r} vs baseline: {example['value_b'][:100]!r}"
            )

    return lines


def test_matches_baseline(run_dir: Path, gas: str, gas_requested: bool, baseline_dir: Path) -> None:
    """
    Check that a run's files for one gas are identical to the baseline's
    """
    if gas not in gases_in(run_dir):
        msg = f"{gas} has no files in {run_dir.name}"
        if gas_requested:
            pytest.fail(msg)

        pytest.skip(msg)

    result = dt.compare_bundles(run_dir, baseline_dir, gases=[gas])

    problems = describe_problems(result, run_name=run_dir.name)
    if problems:
        header = f"{gas} in {run_dir} differs from baseline {baseline_dir}"
        pytest.fail("\n".join([header, *problems]), pytrace=False)


@pytest.mark.parametrize(
    "interim_gas, in_run, in_baseline",
    [
        pytest.param(gas, in_run, in_baseline, id=f"{gas}-{in_run.split('.')[0]}")
        for gas, files in INTERIM_FILES.items()
        for in_run, in_baseline in files.items()
    ],
)
def test_interim_matches_baseline(
    request: pytest.FixtureRequest, interim_gas: str, in_run: str, in_baseline: str
) -> None:
    """
    Check that intermediate results that aren't in the ESGF-ready files are identical to the baseline's

    The baseline has to be a run of the original workflow.
    """
    run, gases = request.config.getoption("--run"), request.config.getoption("--gas")
    if run is None or (gases and interim_gas not in gases):
        pytest.skip(f"{interim_gas} not requested")

    run_interim = interim_dir(resolve_bundle(run), interim_gas)
    if not run_interim.exists() and not gases:
        pytest.skip(f"{interim_gas} not in {run}")

    run_file = run_interim / in_run
    baseline_file = resolve_bundle(request.config.getoption("--baseline")) / "data" / "interim" / in_baseline
    if run_file.suffix == ".nc":
        xr.testing.assert_identical(
            xr.load_dataarray(run_file, use_cftime=True), xr.load_dataarray(baseline_file, use_cftime=True)
        )
    else:
        pd.testing.assert_frame_equal(pd.read_feather(run_file), pd.read_feather(baseline_file), check_exact=True)
