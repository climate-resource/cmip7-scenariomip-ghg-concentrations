"""
Gridded concentrations: combining global mean, seasonality and latitudinal gradient
"""

from __future__ import annotations

from dataclasses import dataclass
from functools import partial

import numpy as np
import xarray as xr

from cmip7_scenariomip_ghg_generation.units import ur
from cmip7_scenariomip_ghg_generation.xarray_helpers import (
    calculate_cos_lat_weighted_mean_latitude_only,
    convert_time_to_year_month,
    convert_year_month_to_time,
    convert_year_to_time,
)

MAX_ITERATIONS = 10
"""Maximum number of iterations to use when getting rid of unphysical values"""

GASES_WITH_EXTRA_GRADIENT_ADJUSTMENT = ("hfc125", "hfc134a", "hfc152a", "hfc245fa", "hfc32", "hfc4310mee", "so2f2")
"""
Gases whose latitudinal gradient is scaled down further where global mean, seasonality and gradient add up to negative

For other gases, such negative values are an error. The original workflow allows this adjustment only for a list
of gases, with the comment "I haven't thought this through for other gases".
"""


@dataclass(frozen=True)
class GriddedConcentrations:
    """Concentrations of a gas, on all the grids and frequencies we publish"""

    zonal_monthly: xr.DataArray
    """Monthly means on a 15-degree latitudinal grid"""

    global_monthly: xr.DataArray
    """Monthly, global means"""

    global_annual: xr.DataArray
    """Annual, global means"""

    hemispheric_monthly: xr.DataArray
    """Monthly, hemispheric means"""

    hemispheric_annual: xr.DataArray
    """Annual, hemispheric means"""


def combine(  # noqa: PLR0913
    monthly_mean: xr.DataArray,
    seasonality: xr.DataArray,
    latitudinal_gradient: xr.Dataset,
    scenario: str,
    start_year: int,
    gas: str,
) -> xr.DataArray:
    """
    Combine global mean, seasonality and latitudinal gradient

    Parameters
    ----------
    monthly_mean
        Monthly, global means (without seasonality)

    seasonality
        Seasonality

    latitudinal_gradient
        Spatial patterns (EOFs) and their monthly principal components

    scenario
        Scenario to use

    start_year
        First year to keep

    gas
        Gas

    Returns
    -------
    :
        Monthly means on a 15-degree latitudinal grid
    """

    def select(inp):  # type: ignore # works for both data arrays and datasets
        return inp.pint.quantify(unit_registry=ur).sel(scenario=scenario).drop_vars("scenario")

    global_mean = convert_time_to_year_month(select(monthly_mean))
    seasonality_ym = convert_time_to_year_month(convert_year_month_to_time(select(seasonality)))
    gradient_info = select(latitudinal_gradient)
    gradient = convert_time_to_year_month(
        (gradient_info["eofs"] * gradient_info["principal-components-monthly"]).sum("eof")
    )

    seasonality_ym = _remove_unphysical_seasonality(global_mean, seasonality_ym)
    gradient = _remove_unphysical_gradient(global_mean, gradient)
    combined = global_mean + seasonality_ym + gradient
    combined = combined.sel(year=gradient["year"] >= start_year)
    if combined.min() < 0:
        if gas not in GASES_WITH_EXTRA_GRADIENT_ADJUSTMENT:
            msg = f"{gas}: negative concentrations, {combined.min().data}"
            raise NotImplementedError(msg)

        gradient = _reduce_gradient_where_sum_negative(global_mean + seasonality_ym, gradient, combined)

    np.testing.assert_allclose(seasonality_ym.mean("month").data.m, 0.0, atol=1e-5)
    np.testing.assert_allclose(calculate_cos_lat_weighted_mean_latitude_only(gradient).data.m, 0.0, atol=1e-8)

    combined = global_mean + seasonality_ym + gradient
    combined = combined.sel(year=combined["year"] >= start_year)
    if combined["year"].min() != start_year:
        msg = f"{gas}: data starts in {int(combined['year'].min())}, expected {start_year}"
        raise ValueError(msg)

    if combined.min() < 0:
        msg = f"{gas}: negative concentrations, {combined.min().data}"
        raise ValueError(msg)

    return convert_year_month_to_time(combined, day=15)


def create_all_grids(zonal_monthly: xr.DataArray) -> GriddedConcentrations:
    """
    Create all the grids and frequencies we publish

    Parameters
    ----------
    zonal_monthly
        Monthly means on a 15-degree latitudinal grid

    Returns
    -------
    :
        Concentrations on all grids and frequencies
    """
    global_monthly = calculate_cos_lat_weighted_mean_latitude_only(zonal_monthly)
    hemispheric_monthly = xr.concat(
        [
            calculate_cos_lat_weighted_mean_latitude_only(zonal_monthly.sel(lat=in_hemisphere)).assign_coords(lat=lat)
            for lat, in_hemisphere in ((-45.0, zonal_monthly["lat"] < 0), (45.0, zonal_monthly["lat"] > 0))
        ],
        "lat",
    )
    to_time = partial(convert_year_to_time, month=7, day=2, hour=12, calendar="proleptic_gregorian")

    return GriddedConcentrations(
        zonal_monthly=zonal_monthly,
        global_monthly=global_monthly,
        global_annual=to_time(global_monthly.groupby("time.year").mean()),
        hemispheric_monthly=hemispheric_monthly,
        hemispheric_annual=to_time(hemispheric_monthly.groupby("time.year").mean()),
    )


def _years_with_negative_values(concentrations: xr.DataArray) -> xr.DataArray:
    """Get the years which have negative values"""
    lowest = concentrations.min(["lat", "month"])

    return lowest.where(lowest < 0.0, drop=True)["year"]


def _remove_unphysical_seasonality(global_mean: xr.DataArray, seasonality: xr.DataArray) -> xr.DataArray:
    """Set seasonality to zero in years where it would lead to negative values"""
    unphysical_years = _years_with_negative_values(global_mean + seasonality)
    if unphysical_years.size == 0:
        return seasonality

    if not (global_mean.sel(year=unphysical_years).min("month") == 0.0).all():
        msg = f"Seasonality leads to negative values in {unphysical_years.values}, where the global mean isn't zero"
        raise NotImplementedError(msg)

    return xr.where(seasonality["year"].isin(unphysical_years), 0.0, seasonality)


def _remove_unphysical_gradient(global_mean: xr.DataArray, gradient: xr.DataArray) -> xr.DataArray:
    """Scale the latitudinal gradient down in years where it would lead to negative values"""
    unphysical_years = _years_with_negative_values(global_mean + gradient)
    if unphysical_years.size == 0:
        return gradient

    # Iterate to avoid rounding errors
    for _ in range(MAX_ITERATIONS):
        negative_only = xr.where(gradient < 0, gradient, 0.0)
        scale_factor = (global_mean / np.absolute(negative_only).max(["lat"])).min("month")
        scale_factor = xr.where(scale_factor.isnull() | np.isinf(scale_factor), 1.0, scale_factor)
        scale_factor = xr.where(scale_factor["year"].isin(unphysical_years), scale_factor, 1.0)
        if ((scale_factor >= 1.0) | (global_mean == 0.0)).all():
            return gradient

        gradient = gradient * scale_factor

    msg = "Need more iterations to get rid of rounding errors"
    raise RuntimeError(msg)


def _reduce_gradient_where_sum_negative(
    without_gradient: xr.DataArray, gradient: xr.DataArray, combined: xr.DataArray
) -> xr.DataArray:
    """Scale the latitudinal gradient down in years where global mean, seasonality and gradient add up to negative"""
    unphysical_years = combined.where(combined < 0, drop=True)["year"]

    # Iterate to avoid rounding errors
    for _ in range(MAX_ITERATIONS):
        negative_only = xr.where(gradient < 0, gradient, 0.0)
        scale_factor = (without_gradient / np.absolute(negative_only)).min(["month", "lat"])
        scale_factor = xr.where(scale_factor.isnull() | np.isinf(scale_factor), 1.0, scale_factor)
        scale_factor = xr.where(scale_factor["year"].isin(unphysical_years), scale_factor, 1.0)
        if ((scale_factor >= 1.0) | (without_gradient == 0.0)).all():
            break

        gradient = gradient * scale_factor

    # Like the original workflow, carry on even if this hasn't converged:
    # remaining negative values are caught when the parts are added up
    return gradient
