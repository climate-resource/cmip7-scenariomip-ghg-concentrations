"""
Steps shared by gases which have a single projection, i.e. the same one for all scenarios
"""

from __future__ import annotations

import numpy as np
import pandas as pd

FIRST_HISTORICAL_YEAR = 1750
"""First year of the historical concentrations"""

LAST_HISTORICAL_YEAR = 2022
"""Last year of the historical concentrations"""

SCENARIO = "all"
"""Scenario name to use, as the projection applies to all scenarios"""


def to_table(raw: pd.DataFrame) -> pd.DataFrame:
    """
    Reshape source data from its raw format

    Parameters
    ----------
    raw
        Data as in the source files: a "Year" column and one column per gas (e.g. "CFC-11"), in ppt

    Returns
    -------
    :
        Values on 1 January, with years as columns and (unit, ghg) as index
    """
    # Not in the files, you just have to know this
    raw = raw.assign(unit="ppt")

    return (
        raw.rename({c: c.lower().replace("-", "") for c in raw.columns}, axis="columns")
        .set_index(["year", "unit"])
        .melt(ignore_index=False, var_name="ghg")
        .set_index("ghg", append=True)["value"]
        .unstack("year")
    )


def to_mid_year(start_year: pd.DataFrame, gas: str) -> pd.DataFrame:
    """
    Get a gas' values on the middle of each year, i.e. annual means

    Parameters
    ----------
    start_year
        Values on 1 January, with years as columns and (unit, ghg) as index

    gas
        Gas to get

    Returns
    -------
    :
        Values for the middle of each year, with years as columns and (unit, ghg, scenario) as index
    """
    gas_start_year = start_year.loc[start_year.index.get_level_values("ghg") == gas]
    mid_year = (gas_start_year + gas_start_year.shift(-1, axis="columns")) / 2.0
    # Super basic extrapolation, will be fine as it is for 2500
    mid_year[2500] = 2 * mid_year[2499] - mid_year[2498]

    return pd.concat({SCENARIO: mid_year}, names=["scenario"]).reorder_levels(["unit", "ghg", "scenario"])


def extend_back_with_zeros(annual: pd.DataFrame) -> pd.DataFrame:
    """
    Extend annual data back to the first historical year, with zeros

    Parameters
    ----------
    annual
        Annual data, with years as columns

    Returns
    -------
    :
        Data, starting in the first historical year
    """
    out = annual.copy()
    out.loc[:, np.arange(FIRST_HISTORICAL_YEAR, annual.columns.min())] = 0.0

    return out.sort_index(axis="columns")
