"""
Latitudinal gradient
"""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd
import pint
import xarray as xr
import yaml

from cmip7_scenariomip_ghg_generation.inputs import find_one
from cmip7_scenariomip_ghg_generation.mean_preserving_interpolation import (
    LaiKaplanInterpolator,
    interpolate_annual_mean_to_monthly,
)
from cmip7_scenariomip_ghg_generation.mean_preserving_interpolation.lai_kaplan import (
    get_wall_control_points_y_cubic,
)
from cmip7_scenariomip_ghg_generation.units import Q, get_only, ur

MONTHS_PER_YEAR = 12


def scale_with_emissions(
    emissions: pd.DataFrame, historical_interim: Path, last_historical_year: int, gas: str
) -> xr.Dataset:
    """
    Create the latitudinal gradient by scaling its principal component with emissions

    Parameters
    ----------
    emissions
        Annual emissions

    historical_interim
        Folder with the latitudinal gradient behind the historical concentrations

    last_historical_year
        Last year of the historical concentrations

    gas
        Gas

    Returns
    -------
    :
        Spatial patterns (EOFs) and their monthly principal components
    """
    pieces = xr.load_dataset(find_one(historical_interim, f"{gas}_allyears-lat-gradient-eofs-pcs.nc")).pint.quantify(
        unit_registry=ur
    )
    with open(find_one(historical_interim, f"{gas}_pc0-total-emissions-regression.yaml")) as fh:
        regression = yaml.safe_load(fh)

    principal_component = pieces["principal-components"]
    if principal_component["eof"].shape != (1,):
        msg = f"{gas}: expected only one EOF"
        raise ValueError(msg)

    # Change in emissions since the last historical year, in mass units
    mass_emissions = emissions.loc[emissions.index.get_level_values("unit").str.lower().str.contains(gas)]
    unit = get_only(mass_emissions.index.get_level_values("unit"), "unit")
    delta_emissions = mass_emissions.loc[:, last_historical_year:].subtract(
        mass_emissions[last_historical_year], axis="rows"
    )
    delta_emissions_xr = xr.DataArray(
        delta_emissions.values,
        dims=["scenario", "year"],
        coords=dict(scenario=delta_emissions.index.get_level_values("scenario"), year=delta_emissions.columns),
    ).pint.quantify(unit, unit_registry=ur)

    extended = (
        delta_emissions_xr * Q(regression["m"][0], regression["m"][1])
        + principal_component.sel(year=last_historical_year).data
    )
    monthly = _interpolate_to_monthly(extended, last_historical_year)

    return xr.merge(
        [pieces["eofs"], monthly.pint.to("dimensionless")],
        combine_attrs="drop_conflicts",
    ).pint.dequantify()


def _interpolate_to_monthly(principal_component: xr.DataArray, last_historical_year: int) -> xr.DataArray:
    """Interpolate the annual principal component to monthly values"""
    # The scenarios have to stay harmonised until the last month of the historical data.
    # Therefore, use the same wall control point for all scenarios.
    # As a simple choice, use the average across all scenarios.
    fixed_control_point = (
        principal_component.sel(year=[last_historical_year, last_historical_year + 1])
        .mean("year")
        .mean("scenario")
        .data.squeeze()
    )

    def get_wall_control_points(
        intervals_x: pint.UnitRegistry.Quantity,
        intervals_y: pint.UnitRegistry.Quantity,
        control_points_wall_x: pint.UnitRegistry.Quantity,
    ) -> pint.UnitRegistry.Quantity:
        control_points_wall_y = get_wall_control_points_y_cubic(
            intervals_x=intervals_x,
            intervals_y=intervals_y,
            control_points_wall_x=control_points_wall_x,
        )
        # Fix the control point between the last historical month and the first projected month
        control_points_wall_y[np.where(control_points_wall_x == Q(last_historical_year + 1, "yr"))] = (
            fixed_control_point
        )

        return control_points_wall_y

    monthly = xr.concat(
        [
            interpolate_annual_mean_to_monthly(
                values=sda.data.m.squeeze(),
                values_units=principal_component.data.u,
                years=principal_component["year"].values,
                algorithm=LaiKaplanInterpolator(
                    progress_bar=False,
                    get_wall_control_points_y_from_interval_ys=get_wall_control_points,
                ),
                unit_registry=ur,
            ).assign_coords(scenario=scenario)
            for scenario, sda in principal_component.groupby("scenario")
        ],
        dim="scenario",
    )

    # All scenarios should be the same up to the end of the historical data
    last_overlap_month = monthly.sel(
        time=(monthly["time"].dt.year == last_historical_year) & (monthly["time"].dt.month == MONTHS_PER_YEAR)
    )
    np.testing.assert_allclose(last_overlap_month.data.m.squeeze(), last_overlap_month.data.m[0].squeeze(), rtol=1e-3)

    monthly.name = "principal-components-monthly"
    monthly.attrs["description"] = "principal component values on a monthly timestep"

    return monthly
