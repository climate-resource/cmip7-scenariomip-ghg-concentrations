"""
Writing of ESGF-ready files
"""

from __future__ import annotations

import functools
from collections.abc import Iterable
from functools import partial
from pathlib import Path
from typing import Any

import cf_xarray.accessor
import cftime
import numpy as np
import xarray as xr
from attrs import evolve
from input4mips_validation.cvs import Input4MIPsCVs
from input4mips_validation.cvs.loading import load_cvs_known_loader
from input4mips_validation.cvs.loading_raw import get_raw_cvs_loader
from input4mips_validation.dataset import Input4MIPsDataset
from input4mips_validation.dataset.dataset import prepare_ds_and_get_frequency
from input4mips_validation.dataset.metadata_data_producer_minimum import (
    Input4MIPsDatasetMetadataDataProducerMinimum,
)

from cmip7_scenariomip_ghg_generation.config import EsgfConfig
from cmip7_scenariomip_ghg_generation.constants import VARIABLE_TO_STANDARD_NAME_RENAMING
from cmip7_scenariomip_ghg_generation.gridded import GriddedConcentrations
from cmip7_scenariomip_ghg_generation.input4mips_cvs_helpers import create_source_id, create_source_id_extension
from cmip7_scenariomip_ghg_generation.references import ReferenceInfo
from cmip7_scenariomip_ghg_generation.xarray_helpers import MONTHS_PER_YEAR

# Preparing each file adds CF attributes with cf_xarray, which parses the whole CF standard-name table
# (an XML file) on every call: about 40% of the time it takes to write a file.
# The table doesn't change during a run and cf_xarray only reads it, so parse it only once.
if not hasattr(cf_xarray.accessor.parse_cf_standard_name_table, "cache_info"):
    cf_xarray.accessor.parse_cf_standard_name_table = functools.cache(  # type: ignore[assignment]
        cf_xarray.accessor.parse_cf_standard_name_table
    )

LAST_SCENARIO_YEAR = 2100
"""Last year of the scenarios, everything after that is an extension"""

EXTENSION_YEARS_PER_FILE = 100
"""Number of years in each of the extensions' files"""

COMMENT = (
    "Data compiled by Climate Resource, based on science by many others "
    "(see 'references*' attributes). "
    "For funding information, see the 'funding*' attributes."
)

FUNDING = {
    "funding": (
        "This research has been funded by the European Space Agency (ESA) as part of the "
        "GHG Forcing For CMIP project of the Climate Change Initiative (CCI) "
        "(ESA Contract No. 4000146681/24/I-LR-cl)."
    ),
    "funding_short_names": "GHG Forcing For CMIP",
    "funding_urls": "climate.esa.int/supporting-modelling/cmip-forcing-ghg-concentrations/",
}


def load_cvs(source: str) -> Input4MIPsCVs:
    """
    Load the input4MIPs controlled vocabularies (CVs)

    Parameters
    ----------
    source
        Where to get them from

    Returns
    -------
    :
        Loaded CVs
    """
    return load_cvs_known_loader(get_raw_cvs_loader(source))


def get_source_ids(scenario: str, esgf: EsgfConfig) -> tuple[str, str]:
    """
    Get the source IDs of a scenario and of its extension

    Parameters
    ----------
    scenario
        CMIP scenario name

    esgf
        Settings for the ESGF-ready files

    Returns
    -------
    :
        Source ID of the scenario, source ID of its extension
    """
    source_id = create_source_id(esgf.institution_id, scenario, esgf.version)

    return source_id, create_source_id_extension(source_id, scenario)


def check_source_ids_registered(scenarios: Iterable[str], esgf: EsgfConfig, cvs: Input4MIPsCVs) -> None:
    """
    Check that all source IDs we will use are registered in the CVs

    Parameters
    ----------
    scenarios
        CMIP scenario names

    esgf
        Settings for the ESGF-ready files

    cvs
        CVs

    Raises
    ------
    ValueError
        At least one source ID isn't registered
    """
    needed = [source_id for scenario in scenarios for source_id in get_source_ids(scenario, esgf)]
    if missing := [v for v in needed if v not in cvs.source_id_entries.source_ids]:
        msg = f"Not registered in the input4MIPs CVs ({esgf.input4mips_cvs_source}): {', '.join(missing)}"
        raise ValueError(msg)


def write(  # noqa: PLR0913
    concentrations: GriddedConcentrations,
    gas: str,
    scenario: str,
    references: tuple[ReferenceInfo, ...],
    references_extension: tuple[ReferenceInfo, ...],
    esgf: EsgfConfig,
    cvs: Input4MIPsCVs,
    out_dir: Path,
    comment: str = COMMENT,
) -> None:
    """
    Write all ESGF-ready files of a gas and scenario

    Parameters
    ----------
    concentrations
        Concentrations to write

    gas
        Gas

    scenario
        CMIP scenario name

    References
    ----------
        References that apply to the scenario

    references_extension
        References that apply to the scenario's extension

    esgf
        Settings for the ESGF-ready files

    cvs
        CVs

    out_dir
        Folder in which to write the files

    comment
        Comment to write in the files
    """
    years = concentrations.global_annual["time"].dt.year.values
    first_year, last_year = int(years[0]), int(years[-1])
    source_id, source_id_extension = get_source_ids(scenario, esgf)

    parts = [(source_id, range(first_year, LAST_SCENARIO_YEAR + 1), references)]
    parts.extend(
        (source_id_extension, range(start, min(start + EXTENSION_YEARS_PER_FILE, last_year + 1)), references_extension)
        for start in range(LAST_SCENARIO_YEAR + 1, last_year, EXTENSION_YEARS_PER_FILE)
    )

    # TODO: calculate nominal resolution rather than guessing
    for data, grid_label, nominal_resolution, is_annual in (
        (concentrations.zonal_monthly, "gnz", "2500 km", False),
        (concentrations.global_monthly, "gm", "10000 km", False),
        (concentrations.global_annual, "gm", "10000 km", True),
        (concentrations.hemispheric_monthly, "gr1z", "10000 km", False),
        (concentrations.hemispheric_annual, "gr1z", "10000 km", True),
    ):
        ds = _to_dataset(data, gas)
        for part_source_id, part_years, part_references in parts:
            _write_file(
                ds=ds.sel(time=ds["time"].dt.year.isin(part_years)),
                gas=gas,
                is_annual=is_annual,
                metadata_minimum=Input4MIPsDatasetMetadataDataProducerMinimum(
                    grid_label=grid_label,
                    nominal_resolution=nominal_resolution,
                    source_id=part_source_id,
                    target_mip="ScenarioMIP",
                ),
                non_input4mips_metadata={**FUNDING, **_references_metadata(part_references)},
                doi=esgf.doi,
                comment=comment,
                cvs=cvs,
                out_dir=out_dir,
            )


def _to_dataset(data: xr.DataArray, gas: str) -> xr.Dataset:
    """Convert to a dataset with the precision and encoding to use in the files"""
    ds = data.to_dataset(name=gas).pint.dequantify()
    ds[gas] = ds[gas].astype(np.dtypes.Float32DType)
    ds["time"].encoding = {
        "calendar": "proleptic_gregorian",
        "units": "days since 1850-01-01",
        # Time has to be encoded as float
        # to ensure that non-integer days etc. can be handled
        # and the CF-checker doesn't complain.
        "dtype": np.dtypes.Float32DType,
    }
    if "lat" in ds[gas].dims:
        ds["lat"].encoding = {"dtype": np.dtypes.Float16DType}

    return ds


def _references_metadata(references: tuple[ReferenceInfo, ...]) -> dict[str, str]:
    """Get the metadata about references"""
    return {
        "references": " --- ".join(v.reference for v in references),
        "references_short_names": " --- ".join(v.short_name for v in references),
        "references_dois": " --- ".join("No DOI" if v.doi is None else v.doi for v in references),
        "references_urls": " --- ".join(v.url for v in references),
    }


def _write_file(  # noqa: PLR0913
    ds: xr.Dataset,
    gas: str,
    is_annual: bool,
    metadata_minimum: Input4MIPsDatasetMetadataDataProducerMinimum,
    non_input4mips_metadata: dict[str, Any],
    doi: str,
    comment: str,
    cvs: Input4MIPsCVs,
    out_dir: Path,
) -> None:
    """Write a single file"""
    prepared = Input4MIPsDataset.from_data_producer_minimum_information(
        data=ds,
        prepare_func=partial(
            prepare_ds_and_get_frequency,
            dimensions=tuple(str(v) for v in ds[gas].dims),
            time_dimension="time",
            standard_and_or_long_names={
                gas: {"standard_name": VARIABLE_TO_STANDARD_NAME_RENAMING[gas], "long_name": gas},
            },
            add_time_bounds=partial(_add_time_bounds, is_annual=is_annual),
        ),
        metadata_minimum=metadata_minimum,
        cvs=cvs,
        dataset_category="GHGConcentrations",
        realm="atmos",
    )
    data = prepared.data
    data[gas].attrs["cell_methods"] = "area: time: mean"

    Input4MIPsDataset(
        data=data,
        metadata=evolve(prepared.metadata, product="derived", comment=comment, doi=doi),
        cvs=cvs,
        non_input4mips_metadata=non_input4mips_metadata,
    ).write(out_dir)


def _add_time_bounds(ds: xr.Dataset, is_annual: bool, output_dim_bounds: str = "bounds") -> xr.Dataset:
    """
    Add time bounds: from the start of each month (or year) to the start of the next

    Gives the same result as `input4mips_validation.xarray_helpers.add_time_bounds`,
    but loops over plain integers instead of xarray objects, which is about 100 times faster.
    Like the original, it modifies `ds`.
    """
    variable = "time"
    bname = f"{variable}_bounds"
    if bname in ds.variables:
        msg = f"Bounds variable name {bname!r} already exists!"
        raise ValueError(msg)

    years = ds[variable].dt.year.values.tolist()
    if is_annual:
        bounds = [(cftime.datetime(y, 1, 1), cftime.datetime(y + 1, 1, 1)) for y in years]
    else:
        months = ds[variable].dt.month.values.tolist()
        if len(set(zip(years, months))) != len(years):
            msg = "The years and months are not unique"
            raise ValueError(msg)

        bounds = [
            (cftime.datetime(y, m, 1), cftime.datetime(y + m // MONTHS_PER_YEAR, m % MONTHS_PER_YEAR + 1, 1))
            for y, m in zip(years, months)
        ]

    ds[bname] = xr.DataArray(
        bounds,
        dims=(variable, output_dim_bounds),
        coords={variable: ds[variable], output_dim_bounds: [0, 1]},
    ).transpose(..., output_dim_bounds)
    ds[variable].attrs["bounds"] = bname
    # Same encoding as time, which is very important for writing to disk
    ds[bname].encoding = ds[variable].encoding

    return ds
