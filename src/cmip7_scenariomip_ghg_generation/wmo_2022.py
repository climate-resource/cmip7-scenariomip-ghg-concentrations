"""
Annual-mean concentrations from WMO (2022)
"""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd
import xarray as xr

from cmip7_scenariomip_ghg_generation.references import (
    MEINSHAUSEN_ET_AL_SCENARIOS,
    NICHOLLS_ET_AL_HISTORICAL,
    NICHOLLS_ET_AL_SCENARIOS,
    WMO_2022,
)

GASES = (
    "ccl4",
    "cfc11",
    "cfc12",
    "cfc113",
    "cfc114",
    "cfc115",
    "ch3br",
    "ch3ccl3",
    "ch3cl",
    "halon1211",
    "halon1301",
    "halon2402",
)
"""Gases that use WMO (2022) and have been ported"""

REFERENCES = (NICHOLLS_ET_AL_HISTORICAL, NICHOLLS_ET_AL_SCENARIOS, MEINSHAUSEN_ET_AL_SCENARIOS, WMO_2022)
"""References that apply to these gases (both for the scenarios and their extensions)"""

LAST_HISTORICAL_YEAR = 2022
"""Last year we expect in the historical concentrations"""

SCENARIO = "all"
"""Scenario name to use: there is only one projection, which applies to all scenarios"""


def clean(raw_file: Path) -> pd.DataFrame:
    """
    Clean the WMO (2022) spreadsheet

    Parameters
    ----------
    raw_file
        Path to the spreadsheet

    Returns
    -------
    :
        Mixing ratios on 1 January, with years as columns and (unit, ghg) as index
    """
    raw = pd.read_excel(raw_file)
    # Not in the file, you just have to know this
    raw["unit"] = "ppt"

    return (
        raw.rename({c: c.lower().replace("-", "") for c in raw.columns}, axis="columns")
        .set_index(["year", "unit"])
        .melt(ignore_index=False, var_name="ghg")
        .set_index("ghg", append=True)["value"]
        .unstack("year")
    )


def to_mid_year(cleaned: pd.DataFrame, gas: str) -> pd.DataFrame:
    """
    Get a gas' values on the middle of each year, i.e. annual means

    Parameters
    ----------
    cleaned
        Cleaned data, on 1 January

    gas
        Gas to get

    Returns
    -------
    :
        Values for the middle of each year
    """
    start_year = cleaned.loc[cleaned.index.get_level_values("ghg") == gas]
    mid_year = (start_year + start_year.shift(-1, axis="columns")) / 2.0
    # Super basic extrapolation, will be fine as it is for 2500
    mid_year[2500] = 2 * mid_year[2499] - mid_year[2498]

    return mid_year


def create_annual_mean(mid_year: pd.DataFrame, historical: xr.DataArray) -> pd.DataFrame:
    """
    Create annual means, from the last historical year onwards

    Parameters
    ----------
    mid_year
        Values for the middle of each year

    historical
        Historical annual-mean, global-mean concentrations (only used to check that the two line up)

    Returns
    -------
    :
        Annual means, with years as columns and (unit, ghg, scenario) as index
    """
    last_historical_year = int(historical["time"].dt.year.max())
    if last_historical_year != LAST_HISTORICAL_YEAR:
        msg = f"Historical data ends in {last_historical_year}, expected {LAST_HISTORICAL_YEAR}"
        raise ValueError(msg)

    np.testing.assert_allclose(
        historical.sel(time=historical["time"].dt.year == last_historical_year),
        mid_year.loc[:, last_historical_year],
        rtol=2e-3,
    )

    with_scenario = pd.concat({SCENARIO: mid_year}, names=["scenario"]).reorder_levels(["unit", "ghg", "scenario"])

    return with_scenario.loc[:, last_historical_year:]
