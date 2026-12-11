"""
Equivalent species: groups of gases, expressed as the concentration of a single reference gas

The concentration of an equivalent species is the concentration of its reference gas
that has the same radiative effect as all of its components together.
The radiative effect is approximated as concentration times radiative efficiency.
"""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import xarray as xr

from cmip7_scenariomip_ghg_generation.constants import EQUIVALENT_SPECIES_COMPONENTS, GHG_RADIATIVE_EFFICIENCIES
from cmip7_scenariomip_ghg_generation.units import ur
from cmip7_scenariomip_ghg_generation.xarray_helpers import calculate_cos_lat_weighted_mean_latitude_only

GASES = tuple(EQUIVALENT_SPECIES_COMPONENTS)
"""Equivalent species"""


def get_reference_gas(species: str) -> str:
    """
    Get the gas in which an equivalent species is expressed

    Parameters
    ----------
    species
        Equivalent species

    Returns
    -------
    :
        Reference gas, e.g. cfc11 for cfc11eq
    """
    return species.removesuffix("eq")


def load_component(esgf_ready: Path, gas: str, scenario: str) -> xr.DataArray:
    """
    Load the concentrations of a component from the files that have been written for it

    These are in single precision, so using the data from before writing them would give slightly different results.

    Parameters
    ----------
    esgf_ready
        Folder with the ESGF-ready files

    gas
        Component

    scenario
        CMIP scenario name

    Returns
    -------
    :
        Monthly means on a 15-degree latitudinal grid, including the scenario's extension

    Raises
    ------
    FileNotFoundError
        There are no files for this component
    """
    files = list(esgf_ready.rglob(f"{gas}/gnz/**/*-{scenario}-*.nc"))
    if not files:
        msg = f"{gas}: no files for {scenario} in {esgf_ready}"
        raise FileNotFoundError(msg)

    out = xr.concat([xr.load_dataset(f, use_cftime=True)[gas] for f in files], dim="time").sortby("time")
    # The units of latitude can't be handled
    out["lat"].attrs.pop("units")

    return out.pint.quantify(unit_registry=ur)


def combine(components: dict[str, xr.DataArray], species: str) -> tuple[xr.DataArray, pd.DataFrame]:
    """
    Combine the components into an equivalent species

    Parameters
    ----------
    components
        Concentrations of the components

    species
        Equivalent species

    Returns
    -------
    :
        Concentrations of the equivalent species

    :
        How much each component contributes to the annual, global mean,
        with years as columns and (unit, component) as index
    """
    reference_efficiency = GHG_RADIATIVE_EFFICIENCIES[get_reference_gas(species)]

    total = None
    contributions = {}
    for gas in EQUIVALENT_SPECIES_COMPONENTS[species]:
        radiative_effect = components[gas] * GHG_RADIATIVE_EFFICIENCIES[gas]
        total = radiative_effect if total is None else total + radiative_effect

        contribution = calculate_cos_lat_weighted_mean_latitude_only(radiative_effect / reference_efficiency)
        contribution = contribution.groupby("time.year").mean().pint.dequantify()
        contributions[(contribution.attrs["units"], gas)] = contribution.to_series()

    return total / reference_efficiency, pd.DataFrame(contributions).rename_axis(columns=["unit", "component"]).T
