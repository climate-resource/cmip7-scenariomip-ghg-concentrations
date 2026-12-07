"""
Latitudinal gradient
"""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import xarray as xr
import yaml

from cmip7_scenariomip_ghg_generation.inputs import find_one
from cmip7_scenariomip_ghg_generation.inverse_emissions import get_mass_emissions
from cmip7_scenariomip_ghg_generation.mean_preserving_interpolation.lai_kaplan import (
    get_wall_control_points_y_cubic,
)
from cmip7_scenariomip_ghg_generation.monthly import interpolate_to_monthly
from cmip7_scenariomip_ghg_generation.units import Q, load_dataset, to_data_array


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
    pieces = load_dataset(find_one(historical_interim, f"{gas}_allyears-lat-gradient-eofs-pcs.nc"))
    with open(find_one(historical_interim, f"{gas}_pc0-total-emissions-regression.yaml")) as fh:
        regression = yaml.safe_load(fh)

    principal_component = pieces["principal-components"]
    if principal_component["eof"].shape != (1,):
        msg = f"{gas}: expected only one EOF"
        raise ValueError(msg)

    # Change in emissions since the last historical year, in mass units
    mass_emissions = get_mass_emissions(emissions, gas)
    delta_emissions = to_data_array(
        mass_emissions.loc[:, last_historical_year:].subtract(mass_emissions[last_historical_year], axis="rows")
    )

    extended = (
        delta_emissions * Q(regression["m"][0], regression["m"][1])
        + principal_component.sel(year=last_historical_year).data
    )
    monthly = interpolate_to_monthly(
        extended,
        last_historical_year=last_historical_year,
        get_wall_control_points=get_wall_control_points_y_cubic,
        rtol=1e-3,
    )
    monthly.name = "principal-components-monthly"
    monthly.attrs["description"] = "principal component values on a monthly timestep"

    return xr.merge(
        [pieces["eofs"], monthly.pint.to("dimensionless")],
        combine_attrs="drop_conflicts",
    ).pint.dequantify()
