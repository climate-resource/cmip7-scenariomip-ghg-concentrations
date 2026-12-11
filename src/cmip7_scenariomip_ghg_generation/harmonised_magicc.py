"""
Projections from MAGICC, harmonised to the historical concentrations

MAGICC is run on the emission scenarios beforehand (`pixi run run-magicc`).
We use the median over all runs, and harmonise it to the historical concentrations
with gradient-aware harmonisation: in the last historical year, the projection has
the same value and gradient as the history, then it converges back to MAGICC's projection.
"""

from __future__ import annotations

import continuous_timeseries as ct
import numpy as np
import pandas as pd
import xarray as xr
from gradient_aware_harmonisation.add_cubic import harmonise_splines_add_cubic
from gradient_aware_harmonisation.spline import SplineScipy

from cmip7_scenariomip_ghg_generation.constants import GHG_LIFETIMES
from cmip7_scenariomip_ghg_generation.references import (
    FORSTER_ET_AL_AR6_WG1_CH7,
    MEINSHAUSEN_ET_AL_2009,
    MEINSHAUSEN_ET_AL_2011,
    MEINSHAUSEN_ET_AL_SCENARIOS,
    NICHOLLS_ET_AL_HISTORICAL,
    NICHOLLS_ET_AL_SCENARIOS,
    SANDSTAD_ET_AL_2026,
)
from cmip7_scenariomip_ghg_generation.units import Q, get_only

GASES = ("hfc134a", "hfc152a", "hfc23", "hfc245fa", "hfc32", "hfc365mfc", "n2o", "ch4", "co2")
"""Gases that use harmonised MAGICC projections and have been ported"""

INPUT = "magicc_output"
"""Name of the input in the configuration"""

INPUT_DESCRIPTION = "MAGICC results, from runs on the emission scenarios (`pixi run run-magicc`)"
"""What the input data is"""

REFERENCES = (
    NICHOLLS_ET_AL_HISTORICAL,
    NICHOLLS_ET_AL_SCENARIOS,
    MEINSHAUSEN_ET_AL_SCENARIOS,
    MEINSHAUSEN_ET_AL_2009,
    MEINSHAUSEN_ET_AL_2011,
    FORSTER_ET_AL_AR6_WG1_CH7,
)
"""References that apply to these gases, in addition to the scenario's own"""

REFERENCES_EXTENSIONS = (SANDSTAD_ET_AL_2026,)
"""References that apply to the extensions only"""

CONVERGENCE_LIFETIMES = 3
"""Number of lifetimes after the last historical year in which the projection converges back to MAGICC's"""

CONVERGENCE_TIMES = {"n2o": Q(75, "yr"), "ch4": Q(60, "yr"), "co2": Q(15, "yr")}
"""Convergence times of the gases that don't use `CONVERGENCE_LIFETIMES`"""


def harmonise(magicc_median: pd.DataFrame, historical: xr.DataArray, gas: str) -> pd.DataFrame:
    """
    Harmonise MAGICC's projections to the historical concentrations

    Parameters
    ----------
    magicc_median
        MAGICC's median concentrations, with years as columns
        and (at least) unit and cmip_scenario_name in the index

    historical
        Historical annual-mean, global-mean concentrations

    gas
        Gas

    Returns
    -------
    :
        Annual concentrations from the last historical year on, with (unit, scenario, ghg) as index.
        The scenarios are in alphabetical order.
    """
    historical_annual = historical.groupby("time.year").mean()
    target = _to_timeseries(historical_annual["year"].values, historical_annual.values, historical.attrs["units"])

    harmonisation_time = target.time_axis.bounds.max().m
    if gas in CONVERGENCE_TIMES:
        convergence_time = harmonisation_time + CONVERGENCE_TIMES[gas].to("yr").m
    else:
        convergence_time = harmonisation_time + GHG_LIFETIMES[gas].to("yr").m * CONVERGENCE_LIFETIMES

    years = np.arange(harmonisation_time, magicc_median.columns.max() + 1)

    out = []
    for scenario, scenario_median in magicc_median.groupby("cmip_scenario_name"):
        unit = get_only(scenario_median.index.get_level_values("unit"), "unit")
        harmonisee = _to_timeseries(scenario_median.columns.values, scenario_median.values.squeeze(), unit)
        harmonised = harmonise_splines_add_cubic(
            diverge_from=SplineScipy(target.timeseries_continuous.function.ppoly),
            harmonisee=SplineScipy(harmonisee.timeseries_continuous.function.ppoly),
            harmonisation_time=harmonisation_time,
            convergence_time=convergence_time,
        )
        out.append(
            pd.DataFrame(
                harmonised(years)[np.newaxis, :],
                columns=years,
                index=pd.MultiIndex.from_tuples([(unit, scenario, gas)], names=["unit", "scenario", "ghg"]),
            )
        )

    return pd.concat(out)


def _to_timeseries(years: np.ndarray, values: np.ndarray, unit: str) -> ct.Timeseries:
    """Create a timeseries that interpolates linearly between annual values"""
    return ct.Timeseries.from_arrays(
        x=Q(years, "yr"), y=Q(values, unit), interpolation=ct.InterpolationOption.Linear, name=""
    )
