"""
Seasonality
"""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd
import xarray as xr

from cmip7_scenariomip_ghg_generation.inputs import find_one
from cmip7_scenariomip_ghg_generation.units import get_only, ur


def scale_with_annual_mean(annual_mean: pd.DataFrame, historical_interim: Path, gas: str) -> xr.DataArray:
    """
    Create seasonality by scaling the historical relative seasonality with the annual mean

    Parameters
    ----------
    annual_mean
        Annual means of the projections, starting in the last historical year

    historical_interim
        Folder with the seasonality behind the historical concentrations

    gas
        Gas

    Returns
    -------
    :
        Seasonality for each scenario, year, month and latitude
    """
    historical_all_years = _load(historical_interim, f"{gas}_seasonality_fifteen-degree_allyears-monthly.nc")
    try:
        relative = _load(historical_interim, f"{gas}_observational-network_seasonality.nc")
    except FileNotFoundError:
        if not (historical_all_years == 0.0).all():
            msg = f"{gas}: no relative seasonality, so expected zero seasonality"
            raise ValueError(msg) from None

        # Ensure we get relative units
        relative = historical_all_years.isel(year=0) / (1 * historical_all_years.data[0].u)

    first_year = annual_mean.columns.min()
    first_year_values = annual_mean[first_year].values
    # All scenarios start from the same place
    np.testing.assert_allclose(first_year_values, first_year_values[0])
    # The product of relative seasonality and annual mean should give the seasonality that was actually used.
    # Rounding means the differences can be surprisingly big. This still makes sure we're in the right ballpark.
    np.testing.assert_allclose(
        historical_all_years.sel(year=first_year).data.m,
        relative.data.m * first_year_values[0],
        atol=1e-3,
        rtol=1e-2,
    )

    annual_mean_xr = xr.DataArray(
        annual_mean.values,
        dims=["scenario", "year"],
        coords=dict(scenario=annual_mean.index.get_level_values("scenario"), year=annual_mean.columns),
    ).pint.quantify(get_only(annual_mean.index.get_level_values("unit"), "unit"), unit_registry=ur)

    out = (relative * annual_mean_xr).sel(year=annual_mean.columns).pint.dequantify()
    out.name = f"{gas}_seasonality_all_months"

    return out


def _load(folder: Path, pattern: str) -> xr.DataArray:
    """Load the only variable of a file"""
    ds = xr.load_dataset(find_one(folder, pattern)).pint.quantify(unit_registry=ur)

    return ds.to_dataarray().isel(variable=0).drop_vars("variable")
