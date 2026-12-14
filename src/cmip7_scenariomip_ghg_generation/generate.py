"""
Generation of concentration files, from configuration to ESGF-ready files
"""

from __future__ import annotations

import logging
import shutil
from dataclasses import dataclass
from pathlib import Path

import pandas as pd
import xarray as xr
from input4mips_validation.cvs import Input4MIPsCVs

from cmip7_scenariomip_ghg_generation import (
    equivalent_species,
    esgf_files,
    gridded,
    harmonised_magicc,
    inputs,
    inverse_emissions,
    latitudinal_gradient,
    magicc,
    monthly,
    one_box,
    scenario_emissions,
    seasonality,
    single_projection,
    western_et_al_2024,
    wmo_2022,
)
from cmip7_scenariomip_ghg_generation.config import Config, ConfigError, LocalInput, interim_dir, load_config
from cmip7_scenariomip_ghg_generation.constants import EQUIVALENT_SPECIES_COMPONENTS
from cmip7_scenariomip_ghg_generation.references import SCENARIO_REFERENCES, ReferenceInfo
from cmip7_scenariomip_ghg_generation.units import get_only

logger = logging.getLogger(__name__)

HISTORICAL_FILE_PATTERN = "{gas}_*_gm_1750-*.nc"
"""Name of a gas' historical concentrations file (used to find it in a local folder)"""

HISTORICAL_MONTHLY_FILE_PATTERN = "{gas}_*_gm_175001-*.nc"
"""Name of a gas' historical monthly concentrations file (used to find it in a local folder)"""

HISTORICAL_MONTHLY_ZONAL_FILE_PATTERN = "{gas}_*_gnz_175001-*.nc"
"""Name of a gas' historical monthly 15-degree concentrations file (used to find it in a local folder)"""


@dataclass(frozen=True)
class _Projection:
    """Projection of a gas' global means"""

    annual_mean: pd.DataFrame
    """Annual means, from the last historical year onwards"""

    monthly_mean: xr.DataArray
    """Monthly means, history and projection"""

    emissions: pd.DataFrame
    """Emissions with which the latitudinal gradient is scaled"""


def generate(config_file: Path) -> Path:
    """
    Generate all files for a configuration

    Parameters
    ----------
    config_file
        Configuration file

    Returns
    -------
    :
        Output folder of the run

    Raises
    ------
    ConfigError
        The configuration is not valid,
        or a gas needs MAGICC's results and they don't match the configuration

    FileExistsError
        The run's output folder already exists
    """
    config = load_config(config_file)
    supported = (
        *wmo_2022.GASES,
        *western_et_al_2024.GASES,
        *one_box.GASES,
        *harmonised_magicc.GASES,
        *equivalent_species.GASES,
    )
    if unsupported := [gas for gas in config.run.gases if gas not in supported]:
        msg = f"[run] gases: not supported (yet): {', '.join(unsupported)}"
        raise ConfigError(msg)

    for species in (gas for gas in config.run.gases if gas in equivalent_species.GASES):
        if missing := [c for c in EQUIVALENT_SPECIES_COMPONENTS[species] if c not in config.run.gases]:
            msg = f"[run] gases: {species} also needs {', '.join(missing)}"
            raise ConfigError(msg)

    if config.bundle.exists():
        msg = f"{config.bundle} already exists. Use another run id or delete that folder."
        raise FileExistsError(msg)

    if any(gas in harmonised_magicc.GASES for gas in config.run.gases):
        magicc.check_matches(_magicc_folder(config), config)

    cvs = esgf_files.load_cvs(config.esgf.input4mips_cvs_source)
    esgf_files.check_source_ids_registered(config.scenarios, config.esgf, cvs)

    config.bundle.mkdir(parents=True)
    shutil.copyfile(config_file, config.bundle / "config.toml")

    # Equivalent species are made from the other gases' files, so they come last
    for gas in sorted(config.run.gases, key=lambda gas: gas in equivalent_species.GASES):
        if gas in wmo_2022.GASES:
            generate_wmo_2022_gas(gas, config, cvs)
        elif gas in western_et_al_2024.GASES:
            generate_western_et_al_2024_gas(gas, config, cvs)
        elif gas in one_box.GASES:
            generate_one_box_gas(gas, config, cvs)
        elif gas in harmonised_magicc.GASES:
            generate_harmonised_magicc_gas(gas, config, cvs)
        else:
            generate_equivalent_species(gas, config, cvs)

    return config.bundle


def generate_wmo_2022_gas(gas: str, config: Config, cvs: Input4MIPsCVs) -> None:
    """
    Generate all files for a gas that is based on WMO (2022)

    Parameters
    ----------
    gas
        Gas

    config
        Configuration

    cvs
        Controlled vocabularies (CVs)
    """
    source = wmo_2022.read(inputs.get_file(config.inputs.wmo_2022, config.run.downloads))
    projection = _project(gas, source, config)
    # The other steps need information from the history
    if gas not in wmo_2022.GASES_WITHOUT_HISTORY:
        _grid_and_write(projection, gas, config, cvs)


def generate_western_et_al_2024_gas(gas: str, config: Config, cvs: Input4MIPsCVs) -> None:
    """
    Generate all files for a gas that is based on Western et al. (2024)

    Parameters
    ----------
    gas
        Gas

    config
        Configuration

    cvs
        Controlled vocabularies (CVs)
    """
    source = western_et_al_2024.read(inputs.get_file(config.inputs.western_et_al_2024, config.run.downloads))
    projection = _project(gas, western_et_al_2024.extend(source, gas), config)
    _grid_and_write(projection, gas, config, cvs)


def generate_one_box_gas(gas: str, config: Config, cvs: Input4MIPsCVs) -> None:
    """
    Generate all files for a gas that is projected with a one-box model

    Parameters
    ----------
    gas
        Gas

    config
        Configuration

    cvs
        Controlled vocabularies (CVs)
    """
    emissions = _load_scenario_emissions(gas, config)
    historical = _load_historical(gas, config)

    logger.info("%s: annual means (one-box)", gas)
    annual_mean = one_box.project(emissions, historical, gas)
    _save(annual_mean, interim_dir(config.bundle, gas) / "annual-mean.feather")

    _grid_and_write_scenarios(annual_mean, historical, emissions, gas, config, cvs)


def generate_harmonised_magicc_gas(gas: str, config: Config, cvs: Input4MIPsCVs) -> None:
    """
    Generate all files for a gas that is projected with MAGICC, harmonised to the historical concentrations

    Parameters
    ----------
    gas
        Gas

    config
        Configuration

    cvs
        Controlled vocabularies (CVs)
    """
    interim = interim_dir(config.bundle, gas)
    if gas in latitudinal_gradient.GASES_SCALED_WITH_FOSSIL_EMISSIONS:
        emissions = _load_fossil_emissions(gas, config)
    else:
        emissions = _load_scenario_emissions(gas, config)

    historical = _load_historical(gas, config)

    if gas in one_box.GASES_FOR_COMPARISON_WITH_MAGICC:
        logger.info("%s: annual means (one-box, only for comparison)", gas)
        _save(one_box.project(emissions, historical, gas), interim / "one-box-annual-mean.feather")

    logger.info("%s: annual means (harmonised MAGICC)", gas)
    magicc_median = magicc.load_median_concentrations(_magicc_folder(config), config.scenarios, gas)
    _save(magicc_median, interim / "magicc-median.feather")
    annual_mean = harmonised_magicc.harmonise(magicc_median, historical, gas)
    _save(annual_mean, interim / "annual-mean.feather")

    _grid_and_write_scenarios(annual_mean, historical, emissions, gas, config, cvs)


def generate_equivalent_species(species: str, config: Config, cvs: Input4MIPsCVs) -> None:
    """
    Generate all files for an equivalent species

    The files of all its components have to exist already.

    Parameters
    ----------
    species
        Equivalent species

    config
        Configuration

    cvs
        Controlled vocabularies (CVs)
    """
    interim = interim_dir(config.bundle, species)
    components = EQUIVALENT_SPECIES_COMPONENTS[species]
    out_dir = esgf_ready_dir(config)

    zonal_monthly = {}
    contributions = {}
    for scenario in config.scenarios:
        logger.info("%s: combining components for %s", species, scenario)
        zonal_monthly[scenario], contributions[scenario] = equivalent_species.combine(
            {gas: equivalent_species.load_component(out_dir, gas, scenario) for gas in components}, species
        )

    _save(
        xr.concat(
            [v.pint.dequantify().assign_coords(scenario=k) for k, v in zonal_monthly.items()], dim="scenario"
        ).rename(species),
        interim / "zonal-monthly.nc",
    )
    _save(pd.concat(contributions, names=["scenario"]), interim / "contributions.feather")

    for scenario in config.scenarios:
        logger.info("%s: writing files for %s", species, scenario)
        # Like the original workflow, use the reference gas' references, without those that only apply to extensions
        references, _ = get_references(equivalent_species.get_reference_gas(species), scenario, config)
        esgf_files.write(
            gridded.create_all_grids(zonal_monthly[scenario]),
            gas=species,
            scenario=scenario,
            references=references,
            references_extension=references,
            esgf=config.esgf,
            cvs=cvs,
            out_dir=out_dir,
            comment=f"{species} is the equivalent of {', '.join(sorted(components))}. {esgf_files.COMMENT}",
        )


def esgf_ready_dir(config: Config) -> Path:
    """Get the folder for the ESGF-ready files"""
    return config.bundle / "data" / "processed" / "esgf-ready"


def _magicc_folder(config: Config) -> Path:
    """Get the folder with MAGICC's results"""
    # Checked when loading the configuration
    assert isinstance(config.inputs.magicc_output, LocalInput)  # noqa: S101

    return config.inputs.magicc_output.path


def _load_scenario_emissions(gas: str, config: Config) -> pd.DataFrame:
    """Load a gas' emissions in the scenarios"""
    logger.info("%s: scenario emissions", gas)
    all_emissions = scenario_emissions.read(inputs.get_file(config.inputs.scenario_emissions, config.run.downloads))
    emissions = scenario_emissions.get_gas(
        scenario_emissions.get_scenarios(all_emissions, config.scenarios, config.scenario_emissions.harmonisation_year),
        gas,
    )
    _save(emissions, interim_dir(config.bundle, gas) / "scenario-emissions.feather")
    return emissions


def _load_fossil_emissions(gas: str, config: Config) -> pd.DataFrame:
    """Load a gas' fossil emissions in the scenarios"""
    logger.info("%s: fossil emissions", gas)
    emissions = scenario_emissions.read_fossil_gas(
        inputs.get_file(config.inputs.fossil_emissions, config.run.downloads), config.scenarios, gas
    )
    _save(emissions, interim_dir(config.bundle, gas) / "fossil-emissions.feather")
    return emissions


def _grid_and_write_scenarios(  # noqa: PLR0913
    annual_mean: pd.DataFrame,
    historical: xr.DataArray,
    emissions: pd.DataFrame,
    gas: str,
    config: Config,
    cvs: Input4MIPsCVs,
) -> None:
    """
    Create gridded concentrations from a projection per scenario, and write the ESGF-ready files

    The latitudinal gradient is scaled with the emissions.
    """
    projection = _Projection(
        annual_mean=annual_mean,
        monthly_mean=_create_monthly_mean(monthly.stitch_history(annual_mean, historical, gas), gas, config),
        emissions=emissions,
    )
    _grid_and_write(projection, gas, config, cvs)


def _project(gas: str, source: pd.DataFrame, config: Config) -> _Projection:
    """Create the projection of a gas from its source data, which applies to all scenarios"""
    interim = interim_dir(config.bundle, gas)

    logger.info("%s: annual means", gas)
    mid_year = single_projection.to_mid_year(source, gas)
    annual_mean = mid_year.loc[:, single_projection.LAST_HISTORICAL_YEAR :]
    if gas in wmo_2022.GASES_WITHOUT_HISTORY:
        with_history = single_projection.extend_back_with_zeros(mid_year)
    else:
        with_history = monthly.stitch_history(annual_mean, _load_historical(gas, config), gas)

    _save(mid_year, interim / "mid-year.feather")
    _save(annual_mean, interim / "annual-mean.feather")
    monthly_mean = _create_monthly_mean(with_history, gas, config)

    logger.info("%s: inverse emissions", gas)
    emissions = inverse_emissions.calculate(
        monthly_mean, gas, set_all_negative_to_zero=gas in wmo_2022.GASES_WITH_NEGATIVE_EMISSIONS
    )
    _save(emissions, interim / "inverse-emissions.feather")

    return _Projection(annual_mean=annual_mean, monthly_mean=monthly_mean, emissions=emissions)


def _load_historical(gas: str, config: Config, monthly: bool = False, zonal: bool = False) -> xr.DataArray:
    """Load a gas' historical concentrations: global-mean (annual or monthly) or 15-degree (monthly)"""
    if zonal:
        source, pattern = config.inputs.historical_concentrations_monthly_zonal, HISTORICAL_MONTHLY_ZONAL_FILE_PATTERN
    elif monthly:
        source, pattern = config.inputs.historical_concentrations_monthly, HISTORICAL_MONTHLY_FILE_PATTERN
    else:
        source, pattern = config.inputs.historical_concentrations, HISTORICAL_FILE_PATTERN

    historical_file = inputs.get_file_for_gas(source, config.run.downloads, gas=gas, pattern=pattern.format(gas=gas))

    return xr.load_dataset(historical_file)[gas]


def _create_monthly_mean(with_history: pd.DataFrame, gas: str, config: Config) -> xr.DataArray:
    """Create monthly means from annual means (history and projections)"""
    interim = interim_dir(config.bundle, gas)
    _save(with_history, interim / "annual-mean-with-history.feather")

    logger.info("%s: monthly means", gas)
    monthly_mean = monthly.create_monthly_mean(with_history, single_projection.LAST_HISTORICAL_YEAR, gas)
    _save(monthly_mean, interim / "monthly-mean.nc")

    return monthly_mean


References = tuple[tuple[ReferenceInfo, ...], tuple[ReferenceInfo, ...]]
"""References for a scenario, and for its extension"""


def get_references(gas: str, scenario: str, config: Config) -> References:
    """
    Get the references for a gas and scenario

    Parameters
    ----------
    gas
        Gas (not an equivalent species: they use their reference gas' references)

    scenario
        CMIP scenario name

    config
        Configuration

    Returns
    -------
    :
        References for the scenario, and for its extension
    """
    if gas in wmo_2022.GASES:
        return wmo_2022.REFERENCES, wmo_2022.REFERENCES

    if gas in western_et_al_2024.GASES:
        return western_et_al_2024.REFERENCES, western_et_al_2024.REFERENCES

    group = one_box if gas in one_box.GASES else harmonised_magicc
    references = (SCENARIO_REFERENCES[(config.scenarios[scenario].model, scenario)], *group.REFERENCES)

    return references, (*references, *group.REFERENCES_EXTENSIONS)


def _grid_and_write(projection: _Projection, gas: str, config: Config, cvs: Input4MIPsCVs) -> None:
    """
    Create gridded concentrations from a projection and write the ESGF-ready files

    The projection either has one scenario per CMIP scenario,
    or a single one which then applies to all CMIP scenarios.
    """
    interim = interim_dir(config.bundle, gas)
    historical_interim = inputs.get_extracted_archive(config.inputs.historical_interim, config.run.downloads)

    logger.info("%s: seasonality", gas)
    first_year = int(projection.annual_mean.columns.min())
    if gas in seasonality.GASES_SCALED_WITH_NPP:
        npp = magicc.load_median(_magicc_folder(config), config.scenarios, magicc.NPP_VARIABLE)
        # Use the CMIP scenario names, as everywhere else
        npp = npp.reset_index("scenario", drop=True).rename_axis(index={"cmip_scenario_name": "scenario"})
        _save(npp, interim / "magicc-npp.feather")
        seasonal, regression = seasonality.scale_with_npp(
            npp, historical_interim, config.scenario_emissions.harmonisation_year, first_year, gas
        )
        _save(regression, interim / "seasonality-regression.feather")
    else:
        seasonal = seasonality.scale_with_annual_mean(projection.annual_mean, historical_interim, gas)

    _save(seasonal, interim / "seasonality.nc")

    logger.info("%s: latitudinal gradient", gas)
    if gas in latitudinal_gradient.GASES_WITH_CONSTANT_GRADIENT:
        gradient_history = latitudinal_gradient.constant_history(
            _load_historical(gas, config, monthly=True), _load_historical(gas, config, monthly=True, zonal=True), gas
        )
    elif gas in latitudinal_gradient.GASES_WITH_TWO_PATTERNS:
        gradient_history = latitudinal_gradient.load_history_with_regression(
            historical_interim, projection.emissions, config.scenario_emissions.harmonisation_year, gas
        )
    else:
        gradient_history = latitudinal_gradient.load_history(historical_interim, gas)

    if gradient_history.regression is not None:
        _save(gradient_history.regression, interim / "latitudinal-gradient-regression.feather")

    gradient = latitudinal_gradient.scale_with_emissions(projection.emissions, gradient_history, first_year, gas)
    _save(gradient, interim / "latitudinal-gradient.nc")

    projection_scenarios = list(projection.monthly_mean["scenario"].values)
    zonal_monthly = {}
    for projection_scenario in projection_scenarios:
        logger.info("%s: gridded concentrations for %s", gas, projection_scenario)
        zonal_monthly[projection_scenario] = gridded.combine(
            projection.monthly_mean,
            seasonal,
            gradient,
            scenario=projection_scenario,
            start_year=config.esgf.files_start_year,
            gas=gas,
        )

    _save(
        xr.concat(
            [v.pint.dequantify().assign_coords(scenario=k) for k, v in zonal_monthly.items()], dim="scenario"
        ).rename(gas),
        interim / "zonal-monthly.nc",
    )

    for scenario in config.scenarios:
        projection_scenario = scenario if scenario in zonal_monthly else get_only(projection_scenarios, "projection")
        logger.info("%s: writing files for %s", gas, scenario)
        references, references_extension = get_references(gas, scenario, config)
        esgf_files.write(
            gridded.create_all_grids(zonal_monthly[projection_scenario]),
            gas=gas,
            scenario=scenario,
            references=references,
            references_extension=references_extension,
            esgf=config.esgf,
            cvs=cvs,
            out_dir=esgf_ready_dir(config),
        )


def _save(data: pd.DataFrame | xr.DataArray | xr.Dataset, out: Path) -> None:
    """
    Save intermediate data

    This is only for inspection (see `diagnostics/`), the workflow never reads it back.
    """
    out.parent.mkdir(parents=True, exist_ok=True)
    if isinstance(data, pd.DataFrame):
        data.to_feather(out)
    else:
        data.to_netcdf(out)
