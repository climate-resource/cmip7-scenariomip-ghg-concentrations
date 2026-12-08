"""
Emission scenarios from the emissions team
"""

from __future__ import annotations

from functools import partial
from pathlib import Path

import pandas as pd
from gcages.harmonisation.common import assert_harmonised
from gcages.renaming import SupportedNamingConventions, convert_variable_name
from pandas_openscm.accessors import register_pandas_accessor
from pandas_openscm.io import load_timeseries_csv

from cmip7_scenariomip_ghg_generation.config import Scenario

register_pandas_accessor()


def read(csv_file: Path) -> pd.DataFrame:
    """
    Read the emissions file

    Parameters
    ----------
    csv_file
        Path to the file

    Returns
    -------
    :
        All emissions, with years as columns and (model, scenario, region, variable, unit) as index
    """
    return load_timeseries_csv(
        csv_file,
        index_columns=["model", "scenario", "region", "variable", "unit"],
        out_columns_type=int,
        out_columns_name="year",
    )


def get_scenarios(all_emissions: pd.DataFrame, scenarios: dict[str, Scenario], harmonisation_year: int) -> pd.DataFrame:
    """
    Get the emission scenarios we use, and check that they are harmonised to history

    Parameters
    ----------
    all_emissions
        All emissions, as read from the file

    scenarios
        Scenarios to get, by CMIP scenario name

    harmonisation_year
        Year in which the scenarios should equal historical emissions

    Returns
    -------
    :
        Emissions of the scenarios, in the order they are in the file,
        with years as columns and (unit, scenario, variable) as index.
        The scenario is the CMIP scenario name and variables use gcages naming.
    """
    history = all_emissions.loc[all_emissions.index.get_level_values("scenario") == "historical"]
    history = history.reset_index(["model", "scenario"], drop=True)
    cmip_names = {(v.model, v.scenario): k for k, v in scenarios.items()}

    out = []
    for (model, scenario), msdf in all_emissions.groupby(["model", "scenario"], sort=False):
        if (model, scenario) not in cmip_names:
            continue

        scenario_emissions = msdf.dropna(how="all", axis="columns")
        assert_harmonised(scenario_emissions, history=history, harmonisation_time=harmonisation_year)
        out.append(scenario_emissions.pix.assign(scenario=cmip_names[(model, scenario)]))

    if missing := set(scenarios) - {df.index.get_level_values("scenario")[0] for df in out}:
        msg = f"Scenarios not in the emissions file: {sorted(missing)}"
        raise ValueError(msg)

    return (
        pd.concat(out)
        .pix.project(["unit", "scenario", "variable"])
        .openscm.update_index_levels(
            {
                "variable": partial(
                    convert_variable_name,
                    from_convention=SupportedNamingConventions.CMIP7_SCENARIOMIP,
                    to_convention=SupportedNamingConventions.GCAGES,
                )
            }
        )
    )


def get_gas(emissions: pd.DataFrame, gas: str) -> pd.DataFrame:
    """
    Get a gas' emissions

    Parameters
    ----------
    emissions
        Emissions of all gases

    gas
        Gas

    Returns
    -------
    :
        The gas' emissions (in mass units)
    """
    out = emissions.loc[emissions.index.get_level_values("variable").str.lower() == f"emissions|{gas}"]
    if out.empty:
        msg = f"No emissions of {gas}"
        raise ValueError(msg)

    return out
