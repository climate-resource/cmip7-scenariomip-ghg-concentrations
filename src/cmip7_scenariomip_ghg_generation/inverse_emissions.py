"""
Inverse emissions, i.e. the emissions that are consistent with given concentrations
"""

from __future__ import annotations

import numpy as np
import pandas as pd
import pint.testing
import xarray as xr

from cmip7_scenariomip_ghg_generation.constants import GHG_LIFETIMES, GHG_MOLECULAR_MASSES
from cmip7_scenariomip_ghg_generation.mean_preserving_interpolation import (
    LaiKaplanInterpolator,
    mean_preserving_interpolation,
)
from cmip7_scenariomip_ghg_generation.mean_preserving_interpolation.lai_kaplan import (
    get_wall_control_points_y_linear_with_flat_override_on_left,
)
from cmip7_scenariomip_ghg_generation.units import Q, ur
from cmip7_scenariomip_ghg_generation.xarray_helpers import MONTHS_PER_YEAR

RESOLUTION_INCREASE = 30
"""Number of steps per month used in the inversion (minimises the discretisation issue)"""

SMALL_VALUE = 1e-8
"""Emissions (in concentration units per year) smaller than this are set to zero"""

NAMES_IN_UNITS = {"hfc4310mee": "hfc4310"}
"""Names of gases in emissions units, where they differ from the gas name"""

SMALL_NEGATIVE_FRACTION = 0.1
"""Negative emissions smaller than this fraction of the maximum emissions are set to zero"""

ATMOSPHERE_MASS = Q(5.137 * 10**18, "kg")
"""CDIAC, https://web.archive.org/web/20170118004650/http://cdiac.ornl.gov/pns/convert.html"""

MOLAR_MASS_DRY_AIR = Q(28.9, "g / mol")
"""https://www.engineeringtoolbox.com/molecular-mass-air-d_679.html"""


def calculate(monthly_mean: xr.DataArray, gas: str, *, set_all_negative_to_zero: bool) -> pd.DataFrame:
    r"""
    Calculate inverse emissions

    We assume that the gas' atmospheric concentration can be modelled by a simple one-box model

    $$
    \frac{dC}{dt} = \alpha E - \frac{C}{\tau}
    $$

    Given we have the concentrations, we can solve for emissions.

    Parameters
    ----------
    monthly_mean
        Monthly-mean concentrations (a single scenario)

    gas
        Gas

    set_all_negative_to_zero
        Whether to set all negative emissions to zero.
        If not, only small ones are set to zero and others are an error.

    Returns
    -------
    :
        Annual emissions, both in concentration units per year and in mass units per year
    """
    if monthly_mean["scenario"].size != 1:
        msg = "Only for gases with a single concentration projection, i.e. there should only be one scenario"
        raise ValueError(msg)

    years = np.unique(monthly_mean["time"].dt.year)
    dt, high_res = _interpolate_to_high_resolution(monthly_mean)

    d_concentrations = high_res[1:] - high_res[:-1]
    # Constant gradient for last step
    d_concentrations = np.hstack([d_concentrations, d_concentrations[-1]])
    emissions_high_res = d_concentrations / dt + high_res / GHG_LIFETIMES[gas]

    # Aggregate up to yearly, which is what we care about (sort of smoothing)
    emissions_monthly = (emissions_high_res.reshape(-1, RESOLUTION_INCREASE) * dt.reshape(-1, RESOLUTION_INCREASE)).sum(
        axis=1
    )
    emissions = emissions_monthly.reshape(-1, MONTHS_PER_YEAR).sum(axis=1) / Q(1, "yr")

    is_negligible = np.abs(emissions).m < SMALL_VALUE
    is_unwanted_negative = emissions < 0.0
    if not set_all_negative_to_zero:
        is_unwanted_negative &= emissions > -SMALL_NEGATIVE_FRACTION * np.max(emissions)

    emissions[is_negligible | is_unwanted_negative] = Q(0.0, emissions.u)
    if (emissions < 0.0).any():
        msg = f"{gas}: negative inverse emissions, {emissions.min()}"
        raise ValueError(msg)

    scenario = monthly_mean["scenario"].item()

    return pd.concat([_to_dataframe(v, years, gas, scenario) for v in (emissions, _to_mass(emissions, gas))])


def get_mass_emissions(emissions: pd.DataFrame, gas: str) -> pd.DataFrame:
    """
    Get the emissions that are in mass units

    Parameters
    ----------
    emissions
        Emissions, in any units

    gas
        Gas

    Returns
    -------
    :
        Emissions in mass units (these are the units that include the gas, e.g. tCCl4 / yr)
    """
    name_in_unit = NAMES_IN_UNITS.get(gas, gas)

    return emissions.loc[emissions.index.get_level_values("unit").str.lower().str.contains(name_in_unit)]


def _interpolate_to_high_resolution(
    monthly_mean: xr.DataArray,
) -> tuple[pint.UnitRegistry.Quantity, pint.UnitRegistry.Quantity]:
    """Interpolate to higher resolution, returns time steps and high-resolution values"""
    monthly_mean = monthly_mean.pint.quantify(unit_registry=ur)

    x_bounds_in = np.array([v.year * MONTHS_PER_YEAR + v.month - 1 for v in monthly_mean["time"].values], dtype=float)
    x_bounds_in = Q(np.hstack([x_bounds_in, x_bounds_in[-1] + 1]), "month")

    steps = Q(np.arange(0, 1, 1 / RESOLUTION_INCREASE), x_bounds_in.u)
    x_bounds_out = (x_bounds_in[:-1, np.newaxis] + steps[np.newaxis, :]).flatten()
    x_bounds_out = np.round(np.hstack([x_bounds_out, x_bounds_out[-1] + steps[1]]), 8)
    pint.testing.assert_equal(x_bounds_in[-1], x_bounds_out[-1])

    high_res = mean_preserving_interpolation(
        x_bounds_in=x_bounds_in,
        y_in=monthly_mean.data.squeeze(),
        x_bounds_out=x_bounds_out,
        algorithm=LaiKaplanInterpolator(
            get_wall_control_points_y_from_interval_ys=get_wall_control_points_y_linear_with_flat_override_on_left,
            progress_bar=False,
            min_val=Q(0, "ppt"),
        ),
        verify_output_is_mean_preserving=True,
        rtol=1e-8,
    )

    return x_bounds_out[1:] - x_bounds_out[:-1], high_res


def _to_mass(emissions: pint.UnitRegistry.Quantity, gas: str) -> pint.UnitRegistry.Quantity:
    """Convert emissions from concentration units per year to mass units per year"""
    atmosphere_moles = (ATMOSPHERE_MASS / MOLAR_MASS_DRY_AIR).to("mole")
    fraction_factor = Q(1e-6, "1 / ppm")

    # Check against CDIAC
    cdiac_mass_one_ppm_co2 = 2.13
    mass_one_ppm_co2 = atmosphere_moles * fraction_factor * Q(12.01, "gC / mole")
    if np.round(mass_one_ppm_co2.to("GtC / ppm").m, 2) != cdiac_mass_one_ppm_co2:
        msg = f"Mass of one ppm CO2 does not match CDIAC: {mass_one_ppm_co2}"
        raise ValueError(msg)

    molecular_mass = GHG_MOLECULAR_MASSES[gas]
    alpha = 1 / (atmosphere_moles * fraction_factor * molecular_mass)
    mass_unit = str(molecular_mass.u).replace(" / mole", "").replace("g", "t") + " / yr"

    return (emissions / alpha).to(mass_unit)


def _to_dataframe(emissions: pint.UnitRegistry.Quantity, years: np.ndarray, gas: str, scenario: str) -> pd.DataFrame:
    """Convert emissions to a dataframe"""
    return pd.DataFrame(
        emissions.m[np.newaxis, :],
        columns=years,
        index=pd.MultiIndex.from_tuples(
            [(gas, str(emissions.u), "inverse_emissions", scenario)], names=["ghg", "unit", "variable", "scenario"]
        ),
    )
