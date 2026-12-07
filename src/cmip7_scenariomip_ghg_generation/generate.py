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
    esgf_files,
    gridded,
    inputs,
    inverse_emissions,
    latitudinal_gradient,
    monthly,
    seasonality,
    single_projection,
    western_et_al_2024,
    wmo_2022,
)
from cmip7_scenariomip_ghg_generation.config import Config, ConfigError, interim_dir, load_config
from cmip7_scenariomip_ghg_generation.references import ReferenceInfo

logger = logging.getLogger(__name__)

HISTORICAL_FILE_PATTERN = "{gas}_*_gm_1750-*.nc"
"""Name of a gas' historical concentrations file (used to find it in a local folder)"""


@dataclass(frozen=True)
class _Projection:
    """Projection of a gas' global means"""

    annual_mean: pd.DataFrame
    """Annual means, from the last historical year onwards"""

    monthly_mean: xr.DataArray
    """Monthly means, history and projection"""

    emissions: pd.DataFrame
    """Inverse emissions"""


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
        The configuration is not valid

    FileExistsError
        The run's output folder already exists
    """
    config = load_config(config_file)
    if unsupported := [gas for gas in config.run.gases if gas not in (*wmo_2022.GASES, *western_et_al_2024.GASES)]:
        msg = f"[run] gases: not supported (yet): {', '.join(unsupported)}"
        raise ConfigError(msg)

    if config.bundle.exists():
        msg = f"{config.bundle} already exists. Use another run id or delete that folder."
        raise FileExistsError(msg)

    cvs = esgf_files.load_cvs(config.esgf.input4mips_cvs_source)
    esgf_files.check_source_ids_registered(config.scenarios, config.esgf, cvs)

    config.bundle.mkdir(parents=True)
    shutil.copyfile(config_file, config.bundle / "config.toml")

    for gas in config.run.gases:
        if gas in wmo_2022.GASES:
            generate_wmo_2022_gas(gas, config, cvs)
        else:
            generate_western_et_al_2024_gas(gas, config, cvs)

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
        _grid_and_write(projection, gas, wmo_2022.REFERENCES, config, cvs)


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
    _grid_and_write(projection, gas, western_et_al_2024.REFERENCES, config, cvs)


def _project(gas: str, source: pd.DataFrame, config: Config) -> _Projection:
    """Create the projection of a gas from its source data, which applies to all scenarios"""
    interim = interim_dir(config.bundle, gas)

    logger.info("%s: annual means", gas)
    mid_year = single_projection.to_mid_year(source, gas)
    annual_mean = mid_year.loc[:, single_projection.LAST_HISTORICAL_YEAR :]
    if gas in wmo_2022.GASES_WITHOUT_HISTORY:
        with_history = single_projection.extend_back_with_zeros(mid_year)
    else:
        historical_file = inputs.get_file_for_gas(
            config.inputs.historical_concentrations,
            config.run.downloads,
            gas=gas,
            pattern=HISTORICAL_FILE_PATTERN.format(gas=gas),
        )
        with_history = monthly.stitch_history(annual_mean, xr.load_dataset(historical_file)[gas], gas)

    _save(mid_year, interim / "mid-year.feather")
    _save(annual_mean, interim / "annual-mean.feather")
    _save(with_history, interim / "annual-mean-with-history.feather")

    logger.info("%s: monthly means", gas)
    monthly_mean = monthly.create_monthly_mean(with_history, single_projection.LAST_HISTORICAL_YEAR, gas)
    _save(monthly_mean, interim / "monthly-mean.nc")

    logger.info("%s: inverse emissions", gas)
    emissions = inverse_emissions.calculate(
        monthly_mean, gas, set_all_negative_to_zero=gas in wmo_2022.GASES_WITH_NEGATIVE_EMISSIONS
    )
    _save(emissions, interim / "inverse-emissions.feather")

    return _Projection(annual_mean=annual_mean, monthly_mean=monthly_mean, emissions=emissions)


def _grid_and_write(
    projection: _Projection, gas: str, references: tuple[ReferenceInfo, ...], config: Config, cvs: Input4MIPsCVs
) -> None:
    """Create gridded concentrations from a projection and write the ESGF-ready files"""
    interim = interim_dir(config.bundle, gas)
    historical_interim = inputs.get_extracted_archive(config.inputs.historical_interim, config.run.downloads)

    logger.info("%s: seasonality", gas)
    seasonal = seasonality.scale_with_annual_mean(projection.annual_mean, historical_interim, gas)
    _save(seasonal, interim / "seasonality.nc")

    logger.info("%s: latitudinal gradient", gas)
    gradient = latitudinal_gradient.scale_with_emissions(
        projection.emissions, historical_interim, int(projection.annual_mean.columns.min()), gas
    )
    _save(gradient, interim / "latitudinal-gradient.nc")

    logger.info("%s: gridded concentrations", gas)
    zonal_monthly = gridded.combine(
        projection.monthly_mean,
        seasonal,
        gradient,
        scenario=projection.monthly_mean["scenario"].item(),
        start_year=config.esgf.files_start_year,
        gas=gas,
    )
    concentrations = gridded.create_all_grids(zonal_monthly)
    _save(zonal_monthly.pint.dequantify().rename(gas), interim / "zonal-monthly.nc")

    # There is only one projection, so the data is the same for all scenarios
    for scenario in config.scenarios:
        logger.info("%s: writing files for %s", gas, scenario)
        esgf_files.write(
            concentrations,
            gas=gas,
            scenario=scenario,
            references=references,
            references_extension=references,
            esgf=config.esgf,
            cvs=cvs,
            out_dir=config.bundle / "data" / "processed" / "esgf-ready",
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
