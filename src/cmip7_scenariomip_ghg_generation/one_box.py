"""
Projections with a one-box model, from scenario emissions
"""

from __future__ import annotations

import numpy as np
import pandas as pd
import xarray as xr

from cmip7_scenariomip_ghg_generation.constants import GHG_LIFETIMES, GHG_MOLECULAR_MASSES
from cmip7_scenariomip_ghg_generation.inverse_emissions import ATMOSPHERE_MASS, MOLAR_MASS_DRY_AIR
from cmip7_scenariomip_ghg_generation.references import (
    MEINSHAUSEN_ET_AL_SCENARIOS,
    NICHOLLS_ET_AL_HISTORICAL,
    NICHOLLS_ET_AL_SCENARIOS,
    SANDSTAD_ET_AL_2026,
)
from cmip7_scenariomip_ghg_generation.units import Q, get_only

GASES = (
    "c2f6",
    "c3f8",
    "c4f10",
    "c5f12",
    "c6f14",
    "c7f16",
    "c8f18",
    "cc4f8",
    "cf4",
    "ch2cl2",
    "chcl3",
    "hfc125",
    "hfc143a",
    "hfc227ea",
    "hfc236fa",
    "hfc4310mee",
    "nf3",
    "sf6",
    "so2f2",
)
"""Gases that use the one-box model and have been ported"""

GASES_FOR_COMPARISON_WITH_MAGICC = ("hfc134a", "hfc152a", "hfc23", "hfc245fa", "hfc32", "hfc365mfc")
"""
Gases whose files come from MAGICC, but which are also projected with the one-box model

The one-box projection is only kept to compare the two methods (only the annual means are created).
"""

INPUT = "scenario_emissions"
"""Name of the input in the configuration"""

INPUT_DESCRIPTION = "emission scenarios, from the emissions team"
"""What the input data is"""

REFERENCES = (NICHOLLS_ET_AL_HISTORICAL, NICHOLLS_ET_AL_SCENARIOS, MEINSHAUSEN_ET_AL_SCENARIOS)
"""References that apply to these gases, in addition to the scenario's own"""

REFERENCES_EXTENSIONS = (SANDSTAD_ET_AL_2026,)
"""References that apply to the extensions only"""

STEPS_PER_YEAR = 12
"""Number of steps per year in the model"""


def project(emissions: pd.DataFrame, historical: xr.DataArray, gas: str) -> pd.DataFrame:
    r"""
    Project concentrations with a one-box model

    The gas is emitted into one well-mixed box and decays with its lifetime:

    $$
    \frac{dC}{dt} = \alpha E - \frac{C}{\tau}
    $$

    Starting from the last historical concentration,
    each year is run in monthly steps with the emissions of the year before.

    Parameters
    ----------
    emissions
        Emissions of the gas, with (unit, scenario, variable) as index

    historical
        Historical annual-mean, global-mean concentrations

    gas
        Gas

    Returns
    -------
    :
        Annual concentrations from the last historical year on, with (unit, scenario, ghg) as index
    """
    historical_annual = historical.groupby("time.year").mean()
    last_historical_year = int(historical_annual["year"].max())
    concentration_unit = historical.attrs["units"]
    emissions_unit = get_only(emissions.index.get_level_values("unit"), "unit")

    atmosphere_moles = (ATMOSPHERE_MASS / MOLAR_MASS_DRY_AIR).to("mole")
    fraction_factor = Q(1e-6, "1 / ppm")
    alpha = 1 / (atmosphere_moles * fraction_factor * GHG_MOLECULAR_MASSES[gas])
    lifetime = GHG_LIFETIMES[gas]

    years = np.arange(last_historical_year, emissions.columns.max() + 1)
    concentrations = Q(np.zeros((emissions.shape[0], years.size)), concentration_unit)
    concentrations[:, 0] = Q(historical_annual.sel(year=last_historical_year).values.squeeze(), concentration_unit)
    for i, year in enumerate(years[1:], start=1):
        c = concentrations[:, i - 1]
        # This isn't perfect with mid-year vs. start-year, but we can't solve that without continuous functions
        year_emissions = Q(emissions[year - 1].values, emissions_unit)
        for _ in range(STEPS_PER_YEAR):
            dt = Q(1 / float(STEPS_PER_YEAR), "yr")
            dc_dt = (alpha * year_emissions) - c / lifetime
            c = c + dt * dc_dt

        concentrations[:, i] = c

    scenarios = emissions.index.get_level_values("scenario")

    return pd.DataFrame(
        concentrations.to("ppt").m,
        columns=years,
        index=pd.MultiIndex.from_arrays(
            [["ppt"] * len(scenarios), scenarios, [gas] * len(scenarios)], names=["unit", "scenario", "ghg"]
        ),
    )
