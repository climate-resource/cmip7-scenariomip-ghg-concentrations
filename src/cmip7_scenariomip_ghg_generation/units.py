"""
Unit registry, and data with units
"""

from __future__ import annotations

from pathlib import Path

import openscm_units
import pandas as pd
import pint_xarray
import xarray as xr

ur = pint_xarray.setup_registry(openscm_units.unit_registry)
"""Unit registry, set up for use with xarray"""

Q = ur.Quantity
"""Quantity, i.e. a value with units"""


def to_data_array(df: pd.DataFrame) -> xr.DataArray:
    """
    Convert annual data from a dataframe to a data array with units

    Parameters
    ----------
    df
        Data, with years as columns, and unit and scenario in the index

    Returns
    -------
    :
        Data with dimensions scenario and year

    Raises
    ------
    ValueError
        There is more than one unit
    """
    units = df.index.get_level_values("unit").unique()
    if len(units) != 1:
        msg = f"Expected one unit, found {list(units)}"
        raise ValueError(msg)

    return xr.DataArray(
        df.values,
        dims=["scenario", "year"],
        coords=dict(scenario=df.index.get_level_values("scenario"), year=df.columns),
    ).pint.quantify(units[0], unit_registry=ur)


def load_dataset(path: Path) -> xr.Dataset:
    """
    Load a netCDF file, with units

    Parameters
    ----------
    path
        Path to the file

    Returns
    -------
    :
        Data with units
    """
    return xr.load_dataset(path).pint.quantify(unit_registry=ur)
