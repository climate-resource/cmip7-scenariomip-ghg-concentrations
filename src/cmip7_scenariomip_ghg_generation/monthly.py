"""
Interpolation of annual means to monthly means
"""

from __future__ import annotations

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
    get_wall_control_points_y_linear_with_flat_override_on_left,
)
from cmip7_scenariomip_ghg_generation.units import Q, get_only, ur

MONTHS_PER_YEAR = 12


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


def interpolate_to_monthly(stitched: pd.DataFrame, overlap_year: int, gas: str) -> xr.DataArray:
    """
    Interpolate annual means to monthly means, preserving the annual means

    Parameters
    ----------
    stitched
        Annual means, history and projections

    overlap_year
        Last year of history

    gas
        Gas

    Returns
    -------
    :
        Monthly means
    """
    units = get_only(stitched.index.get_level_values("unit"), "unit")

    # The scenarios have to stay harmonised until the last month of the overlap year.
    # Therefore, use the same wall control point for all scenarios.
    # As a simple choice, use the average across all scenarios.
    fixed_control_point = Q(stitched.loc[:, overlap_year : overlap_year + 1].mean(axis="columns").mean(), units)

    def get_wall_control_points(
        intervals_x: pint.UnitRegistry.Quantity,
        intervals_y: pint.UnitRegistry.Quantity,
        control_points_wall_x: pint.UnitRegistry.Quantity,
    ) -> pint.UnitRegistry.Quantity:
        control_points_wall_y = get_wall_control_points_y_linear_with_flat_override_on_left(
            intervals_x=intervals_x,
            intervals_y=intervals_y,
            control_points_wall_x=control_points_wall_x,
        )
        # Fix the control point between overlap year month 12 and overlap year + 1 month 1
        control_points_wall_y[np.where(control_points_wall_x == Q(overlap_year + 1, "yr"))] = fixed_control_point

        return control_points_wall_y

    monthly = xr.concat(
        [
            interpolate_annual_mean_to_monthly(
                values=sdf.values.squeeze(),
                values_units=units,
                years=sdf.columns.values,
                algorithm=LaiKaplanInterpolator(
                    get_wall_control_points_y_from_interval_ys=get_wall_control_points,
                    progress_bar=False,
                    min_val=Q(0, units),
                ),
                unit_registry=ur,
            )
            .pint.dequantify()
            .assign_coords(scenario=scenario)
            for scenario, sdf in stitched.groupby("scenario")
        ],
        dim="scenario",
    )

    # All scenarios should be the same up to the end of the overlap year
    last_overlap_month = monthly.sel(
        time=(monthly["time"].dt.year == overlap_year) & (monthly["time"].dt.month == MONTHS_PER_YEAR)
    )
    np.testing.assert_allclose(last_overlap_month.values.squeeze(), last_overlap_month.values[0].squeeze(), rtol=1e-4)

    # TODO: notebook 1000 also compares to the historical monthly values here,
    # but the comparison selects no data (`slice(-6, 0)`) so it isn't ported. Anna is looking into it.

    monthly.name = gas

    return monthly
