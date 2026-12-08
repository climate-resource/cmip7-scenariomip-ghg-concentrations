"""
Latitudinal gradient
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import numpy as np
import pandas as pd
import pint
import xarray as xr
import yaml

from cmip7_scenariomip_ghg_generation.inputs import find_one
from cmip7_scenariomip_ghg_generation.inverse_emissions import get_mass_emissions
from cmip7_scenariomip_ghg_generation.mean_preserving_interpolation.lai_kaplan import (
    get_wall_control_points_y_cubic,
)
from cmip7_scenariomip_ghg_generation.monthly import interpolate_to_monthly
from cmip7_scenariomip_ghg_generation.units import Q, load_dataset, to_data_array, ur
from cmip7_scenariomip_ghg_generation.xarray_helpers import MONTHS_PER_YEAR

GASES_WITH_CONSTANT_GRADIENT = ("c8f18",)
"""
Gases without a historical latitudinal gradient pattern, whose gradient is kept constant

Their pattern comes from the published historical files instead (see `constant_history`).
"""


@dataclass(frozen=True)
class GradientHistory:
    """The historical latitudinal gradient of a gas, and how it relates to emissions"""

    pattern: xr.DataArray
    """Spatial pattern (EOF), with units"""

    strength: xr.DataArray
    """Historical strength of the pattern (principal component), by year, with units"""

    slope: pint.UnitRegistry.Quantity
    """Change in strength per change in emissions"""


def load_history(historical_interim: Path, gas: str) -> GradientHistory:
    """
    Load the historical latitudinal gradient of a gas

    Parameters
    ----------
    history
        Historical latitudinal gradient

    gas
        Gas

    Returns
    -------
    :
        Historical latitudinal gradient
    """
    pieces = load_dataset(find_one(historical_interim, f"{gas}_allyears-lat-gradient-eofs-pcs.nc"))
    with open(find_one(historical_interim, f"{gas}_pc0-total-emissions-regression.yaml")) as fh:
        regression = yaml.safe_load(fh)

    return GradientHistory(
        pattern=pieces["eofs"],
        strength=pieces["principal-components"],
        slope=Q(regression["m"][0], regression["m"][1]),
    )


def constant_history(global_mean_monthly: xr.DataArray, zonal_monthly: xr.DataArray, gas: str) -> GradientHistory:
    """
    Create a constant latitudinal gradient, for gases without a historical gradient pattern

    The pattern is the published zonal values minus the global mean,
    in December of the last historical year.
    This only works for gases without seasonality, otherwise the pattern would include the seasonal cycle.
    The strength is 1 and doesn't change with emissions.

    Parameters
    ----------
    global_mean_monthly
        Historical monthly, global-mean concentrations

    zonal_monthly
        Historical monthly concentrations on the 15-degree latitudinal grid

    gas
        Gas

    Returns
    -------
    :
        Historical latitudinal gradient
    """
    last_historical_year = global_mean_monthly["time"].dt.year.values[-1]
    zonal_monthly["lat"].attrs.pop("units")

    def last_december(data: xr.DataArray) -> xr.DataArray:
        is_last_december = (data["time"].dt.year == last_historical_year) & (data["time"].dt.month == MONTHS_PER_YEAR)
        return data.sel(time=is_last_december).pint.quantify(unit_registry=ur)

    pattern = (
        (last_december(zonal_monthly) - last_december(global_mean_monthly))
        .isel(time=0)
        .assign_coords(eof=0)
        .expand_dims("eof")
    )
    pattern.name = "eofs"

    years = global_mean_monthly.groupby("time.year").mean()["year"]
    strength = xr.DataArray(
        Q(np.ones((years.size, 1)), "dimensionless"),
        dims=("year", "eof"),
        coords=dict(year=years, eof=[0]),
        name="principal-components",
    ).transpose("eof", "year")

    return GradientHistory(pattern=pattern, strength=strength, slope=Q(0.0, f"yr / (kt {gas.upper()})"))


def scale_with_emissions(
    emissions: pd.DataFrame, history: GradientHistory, last_historical_year: int, gas: str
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
    principal_component = history.strength
    if principal_component["eof"].shape != (1,):
        msg = f"{gas}: expected only one EOF"
        raise ValueError(msg)

    # Change in emissions since the last historical year, in mass units
    mass_emissions = get_mass_emissions(emissions, gas)
    delta_emissions = to_data_array(
        mass_emissions.loc[:, last_historical_year:].subtract(mass_emissions[last_historical_year], axis="rows")
    )

    extended = delta_emissions * history.slope + principal_component.sel(year=last_historical_year).data
    monthly = interpolate_to_monthly(
        extended,
        last_historical_year=last_historical_year,
        get_wall_control_points=get_wall_control_points_y_cubic,
        rtol=1e-3,
    )
    monthly.name = "principal-components-monthly"
    monthly.attrs["description"] = "principal component values on a monthly timestep"

    return xr.merge(
        [history.pattern, monthly.pint.to("dimensionless")],
        combine_attrs="drop_conflicts",
    ).pint.dequantify()
