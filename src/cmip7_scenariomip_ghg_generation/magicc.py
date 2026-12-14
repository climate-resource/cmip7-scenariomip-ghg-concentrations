"""
Running MAGICC on the emission scenarios

This is a separate step (`pixi run run-magicc`), because it takes a while.
Its results are saved in a database (all runs and all output variables, as in the original workflow).
"""

from __future__ import annotations

import json
import logging
import os
import shutil
from functools import partial
from pathlib import Path
from typing import Any

import pandas as pd
import pandas_indexing as pix
import pandas_openscm.db
from gcages.renaming import SupportedNamingConventions, convert_variable_name
from gcages.scm_running import convert_openscm_runner_output_names_to_magicc_output_names, run_scms

from cmip7_scenariomip_ghg_generation import inputs, scenario_emissions
from cmip7_scenariomip_ghg_generation.config import (
    Config,
    ConfigError,
    Download,
    LocalInput,
    Scenario,
    load_config,
    load_magicc_inputs,
)
from cmip7_scenariomip_ghg_generation.units import get_only

logger = logging.getLogger(__name__)

START_YEAR = 1750
"""First year of the runs"""

START_SCENARIO_YEAR = 2015
"""First year of the emissions given to MAGICC (it uses its own historical emissions before that)"""

RUN_MODE = "magicc-concentration-to-emissions-switch"
"""How MAGICC is run (saved in the results)"""

DB_BACKEND = "feather"
"""Back-end of the results database"""

OUTPUT_VARIABLES = (
    # GSAT
    "Surface Air Temperature Change",
    # GMST
    "Surface Air Ocean Blended Temperature Change",
    # ERFs
    "Effective Radiative Forcing",
    "Effective Radiative Forcing|Anthropogenic",
    "Effective Radiative Forcing|Aerosols",
    "Effective Radiative Forcing|Aerosols|Direct Effect",
    "Effective Radiative Forcing|Aerosols|Direct Effect|BC",
    "Effective Radiative Forcing|Aerosols|Direct Effect|OC",
    "Effective Radiative Forcing|Aerosols|Direct Effect|SOx",
    "Effective Radiative Forcing|Aerosols|Indirect Effect",
    "Effective Radiative Forcing|Greenhouse Gases",
    "Effective Radiative Forcing|CO2",
    "Effective Radiative Forcing|CH4",
    "Effective Radiative Forcing|N2O",
    "Effective Radiative Forcing|F-Gases",
    "Effective Radiative Forcing|Montreal Protocol Halogen Gases",
    "Effective Radiative Forcing|Ozone",
    "Effective Radiative Forcing|Tropospheric Ozone",
    "Effective Radiative Forcing|Stratospheric Ozone",
    "Effective Radiative Forcing|Solar",
    "Effective Radiative Forcing|Volcanic",
    # Heat uptake
    "Heat Uptake",
    "Heat Uptake|Ocean",
    # Atmospheric concentrations
    "Atmospheric Concentrations|CO2",
    "Atmospheric Concentrations|CH4",
    "Atmospheric Concentrations|N2O",
    "Atmospheric Concentrations|C2F6",
    "Atmospheric Concentrations|C3F8",
    "Atmospheric Concentrations|C4F10",
    "Atmospheric Concentrations|C5F12",
    "Atmospheric Concentrations|C6F14",
    "Atmospheric Concentrations|C7F16",
    "Atmospheric Concentrations|C8F18",
    "Atmospheric Concentrations|cC4F8",
    "Atmospheric Concentrations|CF4",
    "Atmospheric Concentrations|CH2Cl2",
    "Atmospheric Concentrations|CHCl3",
    "Atmospheric Concentrations|HFC125",
    "Atmospheric Concentrations|HFC134a",
    "Atmospheric Concentrations|HFC143a",
    "Atmospheric Concentrations|HFC152a",
    "Atmospheric Concentrations|HFC227ea",
    "Atmospheric Concentrations|HFC23",
    "Atmospheric Concentrations|HFC236fa",
    "Atmospheric Concentrations|HFC245fa",
    "Atmospheric Concentrations|HFC32",
    "Atmospheric Concentrations|HFC365mfc",
    "Atmospheric Concentrations|HFC4310",
    "Atmospheric Concentrations|NF3",
    "Atmospheric Concentrations|SF6",
    "Atmospheric Concentrations|SO2F2",
    # Gases with prescribed concentrations, for comparison
    "Atmospheric Concentrations|CCl4",
    "Atmospheric Concentrations|CFC11",
    "Atmospheric Concentrations|CFC12",
    "Atmospheric Concentrations|CFC113",
    "Atmospheric Concentrations|CFC114",
    "Atmospheric Concentrations|CFC115",
    "Atmospheric Concentrations|CH3Br",
    "Atmospheric Concentrations|CH3CCl3",
    "Atmospheric Concentrations|CH3Cl",
    "Atmospheric Concentrations|Halon1202",
    "Atmospheric Concentrations|Halon1211",
    "Atmospheric Concentrations|Halon1301",
    "Atmospheric Concentrations|Halon2402",
    "Atmospheric Concentrations|HCFC141b",
    "Atmospheric Concentrations|HCFC142b",
    "Atmospheric Concentrations|HCFC22",
    # Carbon cycle
    "Net Atmosphere to Land Flux|CO2",
    "Net Atmosphere to Ocean Flux|CO2",
    "CO2_CURRENT_NPP",
    # Permafrost
    "Net Land to Atmosphere Flux|CO2|Earth System Feedbacks|Permafrost",
    "Net Land to Atmosphere Flux|CH4|Earth System Feedbacks|Permafrost",
    "Sea Level Rise",
)
"""Variables to save"""


def run(config_file: Path) -> Path:
    """
    Run MAGICC on all scenarios of a configuration, and save the results

    Parameters
    ----------
    config_file
        Configuration file

    Returns
    -------
    :
        Folder with the results

    Raises
    ------
    FileExistsError
        The results folder already exists
    """
    config = load_config(config_file)
    out = config.magicc.output
    if out.exists():
        msg = f"{out} already exists. Use another `[magicc] output` or delete that folder."
        raise FileExistsError(msg)

    all_emissions = scenario_emissions.read(inputs.get_file(config.inputs.scenario_emissions, config.run.downloads))
    scenarios = scenario_emissions.select_scenarios(
        all_emissions, config.scenarios, config.scenario_emissions.harmonisation_year
    )
    climate_models_cfgs = load_configurations(config.magicc.probabilistic_distribution)
    os.environ["MAGICC_EXECUTABLE_7"] = str(config.magicc.executable)
    # MAGICC warns "Extending solar RF" in every run, show only its other warnings
    logging.getLogger("openscm_runner.adapters.magicc7._run_magicc_parallel").addFilter(
        lambda record: "Extending solar RF" not in record.getMessage()
    )

    out.mkdir(parents=True)
    shutil.copyfile(config_file, out / "config.toml")
    db = get_db(out)
    for (model, scenario), emissions in scenarios.groupby(["model", "scenario"], sort=False):
        logger.info("MAGICC: %s, %s", model, scenario)
        results = run_scenario(emissions, climate_models_cfgs, n_workers=config.magicc.n_workers)
        db.save(
            results,
            groupby=["climate_model", "model", "scenario", "variable", "run_mode"],
            allow_overwrite=True,
            warn_on_partial_overwrite=False,
            max_workers=config.magicc.n_workers,
        )

    return out


def check_matches(folder: Path, config: Config) -> None:
    """
    Check that MAGICC's results were made from the same inputs as a configuration uses

    MAGICC must have been run with the configuration's emissions input
    and on all of its scenarios (it may have been run on more).
    The emissions input is compared by its `path` or `url`, not by the file's contents.

    Parameters
    ----------
    folder
        Folder with the results of `run`

    config
        Configuration

    Raises
    ------
    ConfigError
        The results don't match the configuration, or the folder isn't the output of `run`
    """
    saved = folder / "config.toml"
    if not saved.is_file():
        msg = (
            f"[inputs.magicc_output]: {folder} has no config.toml, so it is not the output of `pixi run run-magicc`"
            f"{'' if folder.exists() else ' (the folder does not exist)'}"
        )
        raise ConfigError(msg)

    magicc_scenarios, magicc_emissions = load_magicc_inputs(saved)

    problems = []
    run_on = {(s.model, s.scenario) for s in magicc_scenarios.values()}
    if missing := [
        f"{k} ({s.model}, {s.scenario})" for k, s in config.scenarios.items() if (s.model, s.scenario) not in run_on
    ]:
        problems.append(f"scenarios that MAGICC was not run on: {', '.join(missing)}")

    if not _same_input(config.inputs.scenario_emissions, magicc_emissions):
        problems.append(
            f"emissions input: this configuration uses {_describe(config.inputs.scenario_emissions)}, "
            f"MAGICC was run with {_describe(magicc_emissions)}"
        )

    if problems:
        msg = (
            f"[inputs.magicc_output]: the MAGICC results in {folder} don't match this configuration\n- "
            + "\n- ".join(problems)
            + "\nRun `pixi run run-magicc` with this configuration, "
            + "or point [inputs.magicc_output] to matching results."
        )
        raise ConfigError(msg)


def _same_input(a: LocalInput | Download, b: LocalInput | Download) -> bool:
    """Check whether two inputs point to the same path or URL"""
    if isinstance(a, LocalInput) and isinstance(b, LocalInput):
        return a.path.resolve() == b.path.resolve()

    return a == b


def _describe(source: LocalInput | Download) -> str:
    """Describe an input for messages"""
    return f"path {source.path}" if isinstance(source, LocalInput) else f"url {source.url}"


def get_db(folder: Path) -> pandas_openscm.db.OpenSCMDB:
    """
    Get the database with MAGICC's results

    Parameters
    ----------
    folder
        Folder with the results (the database is in its `db` sub-folder)

    Returns
    -------
    :
        Database
    """
    return pandas_openscm.db.OpenSCMDB(
        backend_data=pandas_openscm.db.DATA_BACKENDS.get_instance(DB_BACKEND),
        backend_index=pandas_openscm.db.INDEX_BACKENDS.get_instance(DB_BACKEND),
        db_dir=folder / "db",
    )


def load_configurations(probabilistic_distribution: Path) -> dict[str, list[dict[str, Any]]]:
    """
    Load MAGICC's configurations, one per run

    Parameters
    ----------
    probabilistic_distribution
        File with the parameter sets of the probabilistic distribution

    Returns
    -------
    :
        Configurations, in the form `run_scms` needs
    """
    with open(probabilistic_distribution) as fh:
        raw = json.load(fh)

    common = {
        "startyear": START_YEAR,
        # The end year is set by gcages
        "out_dynamic_vars": convert_openscm_runner_output_names_to_magicc_output_names(OUTPUT_VARIABLES),
        "out_ascii_binary": "BINARY",
        "out_binary_format": 2,
    }
    if badly_converted := [v for v in common["out_dynamic_vars"] if v.upper() != v]:
        msg = f"Output variables without a MAGICC name: {badly_converted}"
        raise ValueError(msg)

    physical = [
        {"run_id": c["paraset_id"], **{k.lower(): v for k, v in c["nml_allcfgs"].items()}}
        for c in raw["configurations"]
    ]
    return {"MAGICC7": [{**common, **p} for p in physical]}


def run_scenario(
    emissions: pd.DataFrame, climate_models_cfgs: dict[str, list[dict[str, Any]]], n_workers: int
) -> pd.DataFrame:
    """
    Run MAGICC on one scenario

    Parameters
    ----------
    emissions
        Emissions of the scenario, as returned by `scenario_emissions.select_scenarios`

    climate_models_cfgs
        Configurations, from `load_configurations`

    n_workers
        Number of runs in parallel

    Returns
    -------
    :
        Results of all runs
    """
    openscm_runner_emissions = emissions.openscm.update_index_levels(
        {
            "variable": partial(
                convert_variable_name,
                from_convention=SupportedNamingConventions.GCAGES,
                to_convention=SupportedNamingConventions.OPENSCM_RUNNER,
            )
        },
    )
    results = run_scms(
        scenarios=openscm_runner_emissions.loc[:, START_SCENARIO_YEAR:],
        climate_models_cfgs=climate_models_cfgs,
        output_variables=OUTPUT_VARIABLES,
        scenario_group_levels=["model", "scenario"],
        n_processes=n_workers,
        db=None,
        verbose=True,
        progress=False,
    )
    return results.pix.assign(run_mode=RUN_MODE)


NPP_VARIABLE = "CO2_CURRENT_NPP"
"""Variable with the net primary production (NPP), i.e. the productivity of plants"""


def load_median_concentrations(folder: Path, scenarios: dict[str, Scenario], gas: str) -> pd.DataFrame:
    """
    Load the median over all runs of a gas' concentrations

    Parameters
    ----------
    folder
        Folder with the results of `run`

    scenarios
        Scenarios to load, by CMIP scenario name

    gas
        Gas

    Returns
    -------
    :
        Median concentrations, with years as columns.
        The index is as in the results (without `run_id`), plus `cmip_scenario_name`.

    Raises
    ------
    ValueError
        The results don't have exactly one variable for the gas' concentrations
    """
    variables = get_db(folder).create_reader().metadata.get_level_values("variable").unique()
    variable = get_only(
        [v for v in variables if v.startswith("Atmospheric Concentrations") and v.lower().endswith(gas)],
        f"concentrations variable for {gas}",
    )

    return load_median(folder, scenarios, variable)


def load_median(folder: Path, scenarios: dict[str, Scenario], variable: str) -> pd.DataFrame:
    """
    Load the median over all runs of a variable

    Parameters
    ----------
    folder
        Folder with the results of `run`

    scenarios
        Scenarios to load, by CMIP scenario name

    variable
        Variable

    Returns
    -------
    :
        Median, with years as columns.
        The index is as in the results (without `run_id`), plus `cmip_scenario_name`.
    """
    reader = get_db(folder).create_reader()
    climate_model = get_only(reader.metadata.get_level_values("climate_model"), "climate model")

    runs = pix.concat(
        [
            reader.load(
                pix.isin(model=s.model, scenario=s.scenario, climate_model=climate_model, variable=variable)
            ).pix.assign(cmip_scenario_name=name)
            for name, s in scenarios.items()
        ]
    )
    return runs.openscm.groupby_except("run_id").median()
