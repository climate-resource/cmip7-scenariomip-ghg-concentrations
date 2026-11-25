"""
Generation of concentration files, from configuration to ESGF-ready files
"""

from __future__ import annotations

import logging
import shutil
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
    wmo_2022,
)
from cmip7_scenariomip_ghg_generation.config import Config, ConfigError, load_config

logger = logging.getLogger(__name__)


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
    if unsupported := [gas for gas in config.run.gases if gas not in wmo_2022.GASES]:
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
        generate_wmo_2022_gas(gas, config, cvs)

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
    interim = config.bundle / "data" / "interim" / gas
    downloads = config.run.downloads

    logger.info("%s: getting inputs", gas)
    wmo_file = inputs.get_file(config.inputs.wmo_2022, downloads, name="wmo-2022.xlsx")
    historical_interim = inputs.get_extracted_archive(
        config.inputs.historical_interim, downloads, name="historical-interim"
    )
    historical_file = inputs.get_matching_file(
        config.inputs.historical_concentrations,
        downloads / "historical-concentrations",
        pattern=f"{gas}_*_gm_1750-*.nc",
    )
    historical = xr.load_dataset(historical_file)[gas]

    logger.info("%s: annual means", gas)
    mid_year = wmo_2022.to_mid_year(wmo_2022.clean(wmo_file), gas)
    annual_mean = wmo_2022.create_annual_mean(mid_year, historical)
    last_historical_year = int(annual_mean.columns.min())
    _save(mid_year, interim / "wmo-2022-mid-year.feather")
    _save(annual_mean, interim / "annual-mean.feather")

    logger.info("%s: monthly means", gas)
    stitched = monthly.stitch_history(annual_mean, historical, gas)
    monthly_mean = monthly.interpolate_to_monthly(stitched, last_historical_year, gas)
    _save(stitched, interim / "annual-mean-with-history.feather")
    _save(monthly_mean, interim / "monthly-mean.nc")

    logger.info("%s: seasonality", gas)
    seasonal = seasonality.scale_with_annual_mean(annual_mean, historical_interim, gas)
    _save(seasonal, interim / "seasonality.nc")

    logger.info("%s: inverse emissions", gas)
    emissions = inverse_emissions.calculate(monthly_mean, gas)
    _save(emissions, interim / "inverse-emissions.feather")

    logger.info("%s: latitudinal gradient", gas)
    gradient = latitudinal_gradient.scale_with_emissions(emissions, historical_interim, last_historical_year, gas)
    _save(gradient, interim / "latitudinal-gradient.nc")

    logger.info("%s: gridded concentrations", gas)
    zonal_monthly = gridded.combine(
        monthly_mean,
        seasonal,
        gradient,
        scenario=wmo_2022.SCENARIO,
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
            references=wmo_2022.REFERENCES,
            references_extension=wmo_2022.REFERENCES,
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
