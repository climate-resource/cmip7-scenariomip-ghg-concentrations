"""
Interpolation of annual means to monthly means
"""

from __future__ import annotations

from typing import Any

import numpy as np
import pandas as pd
import pandas_indexing as pix
import pint
import xarray as xr

from cmip7_scenariomip_ghg_generation.mean_preserving_interpolation import (
    LaiKaplanInterpolator,
    interpolate_annual_mean_to_monthly,
)
from cmip7_scenariomip_ghg_generation.mean_preserving_interpolation.lai_kaplan import (
    GetWallControlPointsY,
    get_wall_control_points_y_linear_with_flat_override_on_left,
)
from cmip7_scenariomip_ghg_generation.units import Q, to_data_array, ur
from cmip7_scenariomip_ghg_generation.xarray_helpers import MONTHS_PER_YEAR


def stitch_history(annual_mean: pd.DataFrame, historical: xr.DataArray, gas: str) -> pd.DataFrame:
    """
    Put the historical annual means in front of the projections

    Parameters
    ----------
    annual_mean
        Annual means of the projections, starting in the last historical year

    historical
        Historical annual-mean, global-mean concentrations

    gas
        Gas

    Returns
    -------
    :
        History (up to and including the first year of `annual_mean`), followed by the projections
    """
    overlap_year = annual_mean.columns.min()
    last_historical_year = int(historical["time"].dt.year.max())
    if last_historical_year != overlap_year:
        msg = f"{gas}: historical data ends in {last_historical_year}, expected {overlap_year}"
        raise ValueError(msg)

    np.testing.assert_allclose(
        historical.sel(time=historical["time"].dt.year == overlap_year).values.squeeze(),
        annual_mean.loc[:, overlap_year],
        rtol=2e-3,
    )

    historical_df = pd.DataFrame(
        historical.values[np.newaxis, :],
        columns=historical["time"].dt.year.values,
        index=pd.MultiIndex.from_tuples([(gas, historical.attrs["units"])], names=["ghg", "unit"]),
    ).rename_axis(columns=annual_mean.columns.name)
    projections = annual_mean.loc[:, overlap_year + 1 :]

    return pix.concat(
        [historical_df.align(projections)[0].dropna(axis="columns"), projections],
        axis="columns",
    )


def create_monthly_mean(stitched: pd.DataFrame, last_historical_year: int, gas: str) -> xr.DataArray:
    """
    Create monthly-mean concentrations from annual means

    Parameters
    ----------
    stitched
        Annual means, history and projections

    last_historical_year
        Last year of history

    gas
        Gas

    Returns
    -------
    :
        Monthly means
    """
    annual = to_data_array(stitched)
    monthly = interpolate_to_monthly(
        annual,
        last_historical_year=last_historical_year,
        get_wall_control_points=get_wall_control_points_y_linear_with_flat_override_on_left,
        rtol=1e-4,
        min_val=Q(0, annual.data.u),
    ).pint.dequantify()
    monthly.name = gas

    # TODO: notebook 1000 also compares to the historical monthly values here,
    # but the comparison selects no data (`slice(-6, 0)`) so it isn't ported. Anna is looking into it.

    return monthly


def interpolate_to_monthly(
    annual: xr.DataArray,
    last_historical_year: int,
    get_wall_control_points: GetWallControlPointsY,
    rtol: float,
    **interpolator_kwargs: Any,
) -> xr.DataArray:
    """
    Interpolate annual means to monthly means, preserving the annual means

    The scenarios stay harmonised until the last month of the last historical year.

    Parameters
    ----------
    annual
        Annual means, with dimensions scenario and year

    last_historical_year
        Last year of history

    get_wall_control_points
        Function that gets the wall control points,
        except the one between the last historical year and the year after

    rtol
        Relative tolerance to use when checking that the scenarios are harmonised

    **interpolator_kwargs
        Passed to the interpolator

    Returns
    -------
    :
        Monthly means, with dimensions scenario and time
    """
    # Use the same control point at the end of the last historical year for all scenarios.
    # As a simple choice, use the average across all scenarios.
    fixed_control_point = (
        annual.sel(year=[last_historical_year, last_historical_year + 1]).mean("year").mean("scenario").data.squeeze()
    )

    def get_wall_control_points_harmonised(
        intervals_x: pint.UnitRegistry.Quantity,
        intervals_y: pint.UnitRegistry.Quantity,
        control_points_wall_x: pint.UnitRegistry.Quantity,
    ) -> pint.UnitRegistry.Quantity:
        control_points_wall_y = get_wall_control_points(
            intervals_x=intervals_x, intervals_y=intervals_y, control_points_wall_x=control_points_wall_x
        )
        is_fixed = np.where(control_points_wall_x == Q(last_historical_year + 1, "yr"))
        control_points_wall_y[is_fixed] = fixed_control_point

        return control_points_wall_y

    algorithm = LaiKaplanInterpolator(
        get_wall_control_points_y_from_interval_ys=get_wall_control_points_harmonised,
        progress_bar=False,
        **interpolator_kwargs,
    )
    monthly = xr.concat(
        [
            interpolate_annual_mean_to_monthly(
                values=scenario_annual.data.m.squeeze(),
                values_units=annual.data.u,
                years=annual["year"].values,
                algorithm=algorithm,
                unit_registry=ur,
            ).assign_coords(scenario=scenario)
            for scenario, scenario_annual in annual.groupby("scenario")
        ],
        dim="scenario",
    )

    last_historical_month = monthly.sel(
        time=(monthly["time"].dt.year == last_historical_year) & (monthly["time"].dt.month == MONTHS_PER_YEAR)
    ).data.m
    np.testing.assert_allclose(last_historical_month.squeeze(), last_historical_month[0].squeeze(), rtol=rtol)

    return monthly
