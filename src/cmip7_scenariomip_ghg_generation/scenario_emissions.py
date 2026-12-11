"""
Emission scenarios from the emissions team
"""

from __future__ import annotations

from functools import partial
from pathlib import Path

import numpy as np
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


def select_scenarios(
    all_emissions: pd.DataFrame, scenarios: dict[str, Scenario], harmonisation_year: int
) -> pd.DataFrame:
    """
    Select the emission scenarios we use, and check that they are harmonised to history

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
        with years as columns and the index as in the file.
        Model and scenario are the names in the file, variables use gcages naming.
    """
    history = all_emissions.loc[all_emissions.index.get_level_values("scenario") == "historical"]
    history = history.reset_index(["model", "scenario"], drop=True)
    wanted = {(v.model, v.scenario) for v in scenarios.values()}

    out = []
    for (model, scenario), msdf in all_emissions.groupby(["model", "scenario"], sort=False):
        if (model, scenario) not in wanted:
            continue

        scenario_emissions = msdf.dropna(how="all", axis="columns")
        assert_harmonised(scenario_emissions, history=history, harmonisation_time=harmonisation_year)
        out.append(scenario_emissions)

    found = {(df.index.get_level_values("model")[0], df.index.get_level_values("scenario")[0]) for df in out}
    if missing := [k for k, v in scenarios.items() if (v.model, v.scenario) not in found]:
        msg = f"Scenarios not in the emissions file: {sorted(missing)}"
        raise ValueError(msg)

    return pd.concat(out).openscm.update_index_levels(
        {
            "variable": partial(
                convert_variable_name,
                from_convention=SupportedNamingConventions.CMIP7_SCENARIOMIP,
                to_convention=SupportedNamingConventions.GCAGES,
            )
        }
    )


def get_scenarios(all_emissions: pd.DataFrame, scenarios: dict[str, Scenario], harmonisation_year: int) -> pd.DataFrame:
    """
    Get the emission scenarios we use, by CMIP scenario name, and check that they are harmonised to history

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
    selected = select_scenarios(all_emissions, scenarios, harmonisation_year)

    return _use_cmip_scenario_names(selected, scenarios)


def _use_cmip_scenario_names(emissions: pd.DataFrame, scenarios: dict[str, Scenario]) -> pd.DataFrame:
    """Replace model and scenario with the CMIP scenario name, the index becomes (unit, scenario, variable)"""
    cmip_names = {(v.model, v.scenario): k for k, v in scenarios.items()}
    index = emissions.index.to_frame(index=False)
    index["scenario"] = [cmip_names[k] for k in zip(index["model"], index["scenario"])]

    return emissions.set_axis(pd.MultiIndex.from_frame(index[["unit", "scenario", "variable"]]))


def read_fossil_gas(csv_file: Path, scenarios: dict[str, Scenario], gas: str) -> pd.DataFrame:
    """
    Read a gas' fossil emissions

    Parameters
    ----------
    csv_file
        Path to the file with emissions split into fossil and biosphere

    scenarios
        Scenarios to get, by CMIP scenario name

    gas
        Gas

    Returns
    -------
    :
        Fossil emissions, history followed by the scenarios, in the order the scenarios are in the file,
        with years as columns and (unit, scenario, variable) as index.
        The scenario is the CMIP scenario name.

    Raises
    ------
    ValueError
        The file doesn't have the gas' history or one of the scenarios

    AssertionError
        The scenarios are not harmonised to history
    """
    everything = load_timeseries_csv(
        csv_file,
        index_columns=["model", "scenario", "variable", "unit"],
        out_columns_type=int,
        out_columns_name="year",
    )
    of_gas = everything.loc[everything.index.get_level_values("variable").str.lower() == f"emissions|{gas}|fossil"]

    history = of_gas.loc[of_gas.index.get_level_values("scenario") == "historical"].dropna(axis="columns")
    if history.shape[0] != 1:
        msg = f"{gas}: expected one timeseries of historical fossil emissions, found {history.shape[0]}"
        raise ValueError(msg)

    wanted = {(v.model, v.scenario) for v in scenarios.values()}
    is_wanted = [(i.model, i.scenario) in wanted for i in of_gas.index.to_frame().itertuples()]
    projections = _use_cmip_scenario_names(of_gas.loc[is_wanted], scenarios)
    if sorted(projections.index.get_level_values("scenario")) != sorted(scenarios):
        msg = f"{gas}: expected fossil emissions for {sorted(scenarios)}, found {list(projections.index)}"
        raise ValueError(msg)

    last_year = history.columns.max()
    np.testing.assert_allclose(projections[last_year], history[last_year].item(), rtol=1e-5)

    out = projections.loc[:, last_year + 1 :]
    if out.isna().any(axis=None):
        msg = f"{gas}: fossil emissions have missing values"
        raise ValueError(msg)

    historical = pd.DataFrame(
        np.repeat(history.to_numpy(), out.shape[0], axis=0), index=out.index, columns=history.columns
    )

    return pd.concat([historical, out], axis="columns")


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
