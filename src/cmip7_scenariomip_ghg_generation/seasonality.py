"""
Seasonality
"""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd
import xarray as xr

from cmip7_scenariomip_ghg_generation.inputs import find_one
from cmip7_scenariomip_ghg_generation.regression import fit_line
from cmip7_scenariomip_ghg_generation.units import Q, get_only, load_dataset, to_data_array, ur

GASES_SCALED_WITH_NPP = ("co2",)
"""Gases whose seasonality changes with the net primary production (NPP) of plants, instead of the annual mean"""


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

    out = (relative * to_data_array(annual_mean)).sel(year=annual_mean.columns).pint.dequantify()
    out.name = f"{gas}_seasonality_all_months"

    return out


def scale_with_npp(
    npp: pd.DataFrame, historical_interim: Path, harmonisation_year: int, first_year: int, gas: str
) -> tuple[xr.DataArray, pd.DataFrame]:
    """
    Create seasonality that changes with the net primary production (NPP) of plants

    The seasonality is a fixed part plus a pattern whose strength changes over time.
    The strength follows the observations as long as there are any, then it changes with NPP.
    How it changes with NPP comes from a regression on the past.

    Parameters
    ----------
    npp
        Net primary production, history and scenarios

    historical_interim
        Folder with the seasonality behind the historical concentrations

    harmonisation_year
        Last year in which all scenarios have the same emissions

    first_year
        First year of the output

    gas
        Gas

    Returns
    -------
    :
        Seasonality for each scenario, year, month and latitude

    :
        Data used in the regression: columns `npp` and `strength`, with years as index
    """
    fixed = _load(historical_interim, f"{gas}_observational-network_seasonality.nc")
    change = load_dataset(find_one(historical_interim, f"{gas}_observational-network_seasonality-change-eofs.nc"))
    if change["eof"].size != 1:
        msg = f"{gas}: expected one pattern of change in seasonality, found {change['eof'].size}"
        raise ValueError(msg)

    change = change.isel(eof=0, drop=True)
    strength = change["principal-components"]
    last_observed_year = int(strength["year"].max())

    # Any scenario will do, they are all the same up to the harmonisation year
    historical_npp = npp.loc[:, :harmonisation_year].iloc[0]
    regression = pd.DataFrame(
        {"npp": historical_npp, "strength": pd.Series(strength.data.m, index=strength["year"].values)}
    ).dropna()
    slope, _ = fit_line(regression)

    npp_unit = get_only(npp.index.get_level_values("unit"), "unit")
    delta_npp = to_data_array(npp.loc[:, last_observed_year:].subtract(npp[last_observed_year], axis="rows"))
    projected = delta_npp * Q(slope, strength.data.u / ur.Unit(npp_unit)) + strength.sel(year=last_observed_year).data
    observed = strength.sel(year=(strength["year"] >= first_year) & (strength["year"] < last_observed_year))
    extended = xr.concat([observed.expand_dims(scenario=projected["scenario"]), projected], dim="year")

    out = (change["eofs"] * extended + fixed).pint.dequantify()
    out.name = f"{gas}_seasonality_all_months"

    return out, regression


def _load(folder: Path, pattern: str) -> xr.DataArray:
    """Load the only variable of a file"""
    return load_dataset(find_one(folder, pattern)).to_dataarray().isel(variable=0).drop_vars("variable")
