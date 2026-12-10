"""
Check the emission scenarios against the inverse emissions of the WMO (2022) and Western et al. (2024) gases

For these gases, the emissions team should have used the inverse emissions
(the emissions that are consistent with the concentration projections).
MAGICC runs on the emissions team's scenarios, so this checks that they match.
After 2100, they aren't expected to match (the extensions were made independently).

Uses the inverse emissions saved by a run of `pixi run generate`.
"""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd

from cmip7_scenariomip_ghg_generation import inputs, inverse_emissions, scenario_emissions, western_et_al_2024, wmo_2022
from cmip7_scenariomip_ghg_generation.config import interim_dir, load_config
from cmip7_scenariomip_ghg_generation.units import Q, get_only

GASES = (*wmo_2022.GASES, *western_et_al_2024.GASES)
"""Gases to check"""

LAST_YEAR = 2100
"""Last year to check"""

ATOL = 0.01
"""Absolute tolerance, in the units of the inverse emissions (as in the original workflow)"""

RTOL = 1e-5
"""Relative tolerance (as in the original workflow)"""


def check(config_file: Path) -> pd.DataFrame:
    """
    Compare the emission scenarios with the inverse emissions of a run

    Parameters
    ----------
    config_file
        Configuration file of the run

    Returns
    -------
    :
        One row per gas and scenario: largest differences, and whether they are within the tolerances

    Raises
    ------
    FileNotFoundError
        The run doesn't have the inverse emissions of all gases
    """
    config = load_config(config_file)
    files = {gas: interim_dir(config.bundle, gas) / "inverse-emissions.feather" for gas in GASES}
    if missing := [gas for gas, file in files.items() if not file.exists()]:
        msg = f"No inverse emissions in {config.bundle} for: {', '.join(missing)}. Generate them first."
        raise FileNotFoundError(msg)

    all_emissions = scenario_emissions.read(inputs.get_file(config.inputs.scenario_emissions, config.run.downloads))
    scenarios = scenario_emissions.get_scenarios(
        all_emissions, config.scenarios, config.scenario_emissions.harmonisation_year
    )

    rows = []
    for gas, file in files.items():
        inverse = inverse_emissions.get_mass_emissions(pd.read_feather(file), gas)
        rows.extend(compare(scenario_emissions.get_gas(scenarios, gas), inverse, gas))

    return pd.DataFrame(rows)


def compare(emissions: pd.DataFrame, inverse: pd.DataFrame, gas: str) -> list[dict[str, object]]:
    """
    Compare a gas' emission scenarios with its inverse emissions

    Parameters
    ----------
    emissions
        Emission scenarios of the gas, with (unit, scenario, variable) as index

    inverse
        Inverse emissions of the gas (one timeseries, in mass units)

    gas
        Gas

    Returns
    -------
    :
        One entry per scenario
    """
    unit = get_only(inverse.index.get_level_values("unit"), "unit")
    years = np.intersect1d(emissions.columns, inverse.columns)
    years = years[years <= LAST_YEAR]
    expected = inverse.loc[:, years].values.squeeze()

    out = []
    for (emissions_unit, scenario), values in emissions.loc[:, years].groupby(["unit", "scenario"], sort=False):
        actual = Q(values.values.squeeze(), emissions_unit).to(unit).m
        diff = np.abs(actual - expected)
        out.append(
            {
                "gas": gas,
                "scenario": scenario,
                "unit": unit,
                "max_abs_diff": diff.max(),
                "max_rel_diff": np.max(diff / np.where(expected == 0.0, np.inf, np.abs(expected))),
                "year_of_max_abs_diff": int(years[diff.argmax()]),
                "ok": bool(np.isclose(actual, expected, atol=ATOL, rtol=RTOL).all()),
            }
        )

    return out
