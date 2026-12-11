"""
Latitudinal gradient
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import numpy as np
import pandas as pd
import pint
import xarray as xr
import yaml

from cmip7_scenariomip_ghg_generation.inputs import find_one
from cmip7_scenariomip_ghg_generation.inverse_emissions import get_mass_emissions
from cmip7_scenariomip_ghg_generation.mean_preserving_interpolation.lai_kaplan import (
    get_wall_control_points_y_cubic,
)
from cmip7_scenariomip_ghg_generation.monthly import interpolate_to_monthly
from cmip7_scenariomip_ghg_generation.units import Q, get_only, load_dataset, to_data_array, ur
from cmip7_scenariomip_ghg_generation.xarray_helpers import MONTHS_PER_YEAR

GASES_WITH_CONSTANT_GRADIENT = ("c8f18",)
"""
Gases without a historical latitudinal gradient pattern, whose gradient is kept constant

Their pattern comes from the published historical files instead (see `constant_history`).
"""

GASES_WITH_TWO_PATTERNS = ("n2o", "ch4")
"""
Gases whose latitudinal gradient is the sum of two patterns

The first pattern's strength is scaled with emissions, using our own regression (see `load_history_with_regression`),
the second pattern's strength is kept constant.
"""

GASES_SCALED_WITH_FOSSIL_EMISSIONS = ("ch4",)
"""Gases whose latitudinal gradient is scaled with fossil emissions, instead of total emissions"""


@dataclass(frozen=True)
class GradientHistory:
    """The historical latitudinal gradient of a gas, and how it relates to emissions"""

    pattern: xr.DataArray
    """Spatial patterns (EOFs), with units. All gases have one, except `GASES_WITH_TWO_PATTERNS`."""

    strength: xr.DataArray
    """Historical strength of the patterns (principal components), by year, with units"""

    slope: pint.UnitRegistry.Quantity
    """Change in strength of the first pattern per change in emissions"""

    regression: pd.DataFrame | None = None
    """Data from which the slope was calculated (only if we calculated it), see `get_regression_data`"""


def load_history(historical_interim: Path, gas: str) -> GradientHistory:
    """
    Load the historical latitudinal gradient of a gas

    Parameters
    ----------
    historical_interim
        Folder with the latitudinal gradient behind the historical concentrations

    gas
        Gas

    Returns
    -------
    :
        Historical latitudinal gradient
    """
    pieces = _load_pieces(historical_interim, gas, n_patterns=1)
    with open(find_one(historical_interim, f"{gas}_pc0-total-emissions-regression.yaml")) as fh:
        regression = yaml.safe_load(fh)

    return GradientHistory(
        pattern=pieces["eofs"],
        strength=pieces["principal-components"],
        slope=Q(regression["m"][0], regression["m"][1]),
    )


def load_history_with_regression(
    historical_interim: Path, emissions: pd.DataFrame, harmonisation_year: int, gas: str
) -> GradientHistory:
    """
    Load the historical latitudinal gradient of a gas with two patterns, and relate the first to emissions

    Parameters
    ----------
    historical_interim
        Folder with the latitudinal gradient behind the historical concentrations

    emissions
        Annual emissions, including the historical ones

    harmonisation_year
        Last year in which all scenarios have the same emissions

    gas
        Gas

    Returns
    -------
    :
        Historical latitudinal gradient
    """
    pieces = _load_pieces(historical_interim, gas, n_patterns=2)
    strength = pieces["principal-components"]
    mass_emissions = get_mass_emissions(emissions, gas)

    regression = get_regression_data(strength.isel(eof=0), mass_emissions, harmonisation_year)
    slope, _ = fit_regression(regression)
    emissions_unit = get_only(mass_emissions.index.get_level_values("unit"), "unit")

    return GradientHistory(
        pattern=pieces["eofs"],
        strength=strength,
        slope=Q(slope, strength.data.u / ur.Unit(emissions_unit)),
        regression=regression,
    )


def get_regression_data(strength: xr.DataArray, mass_emissions: pd.DataFrame, harmonisation_year: int) -> pd.DataFrame:
    """
    Get the historical emissions and strength of a pattern that are used in the regression

    Parameters
    ----------
    strength
        Historical strength of the pattern, by year

    mass_emissions
        Annual emissions of the scenarios

    harmonisation_year
        Last year in which all scenarios have the same emissions

    Returns
    -------
    :
        Columns `emissions` and `strength`, with years as index
    """
    # Any scenario will do, they all have the same emissions up to the harmonisation year
    historical_emissions = mass_emissions.loc[:, :harmonisation_year].iloc[0]

    # [TODO: fix this for future outputs, it probably should be:
    #    diff = pc0.diff("year")
    #    start_non_constant_pc0 = diff["year"].values[np.where(diff != 0.0)[0][0]]   # 1990
    # ]
    # Like the original workflow, use the position of the first change in strength as if it were a year.
    # As the data starts in year 1, this starts two years before the strength first changes
    # (see diagnostics/README_exceptions.md).
    start_year = np.flatnonzero(strength.diff("year") != 0.0)[0]
    historical_strength = pd.Series(strength.data.m, index=strength["year"].values).loc[start_year:]

    out = pd.DataFrame(
        {"emissions": historical_emissions.loc[historical_emissions > 0.0], "strength": historical_strength}
    ).dropna()
    # Years are floats in some of the historical files
    out.index = out.index.astype(int)

    return out


def fit_regression(data: pd.DataFrame) -> tuple[float, float]:
    """
    Fit a line through the strength of a pattern against emissions

    Parameters
    ----------
    data
        Data from `get_regression_data`

    Returns
    -------
    :
        Slope and intercept
    """
    x = data["emissions"].to_numpy()
    slope, intercept = np.linalg.lstsq(np.vstack([x, np.ones(x.size)]).T, data["strength"].to_numpy(), rcond=None)[0]

    return slope, intercept


def _load_pieces(historical_interim: Path, gas: str, n_patterns: int) -> xr.Dataset:
    """Load the patterns (EOFs) and their historical strengths (principal components)"""
    pieces = load_dataset(find_one(historical_interim, f"{gas}_allyears-lat-gradient-eofs-pcs.nc"))
    if pieces["eof"].size != n_patterns:
        msg = f"{gas}: expected {n_patterns} EOF(s), found {pieces['eof'].size}"
        raise ValueError(msg)

    return pieces


def constant_history(global_mean_monthly: xr.DataArray, zonal_monthly: xr.DataArray, gas: str) -> GradientHistory:
    """
    Create a constant latitudinal gradient, for gases without a historical gradient pattern

    The pattern is the published zonal values minus the global mean,
    in December of the last historical year.
    This only works for gases without seasonality, otherwise the pattern would include the seasonal cycle.
    The strength is 1 and doesn't change with emissions.

    Parameters
    ----------
    global_mean_monthly
        Historical monthly, global-mean concentrations

    zonal_monthly
        Historical monthly concentrations on the 15-degree latitudinal grid

    gas
        Gas

    Returns
    -------
    :
        Historical latitudinal gradient
    """
    last_historical_year = global_mean_monthly["time"].dt.year.values[-1]
    zonal_monthly["lat"].attrs.pop("units")

    def last_december(data: xr.DataArray) -> xr.DataArray:
        is_last_december = (data["time"].dt.year == last_historical_year) & (data["time"].dt.month == MONTHS_PER_YEAR)
        return data.sel(time=is_last_december).pint.quantify(unit_registry=ur)

    pattern = (
        (last_december(zonal_monthly) - last_december(global_mean_monthly))
        .isel(time=0)
        .assign_coords(eof=0)
        .expand_dims("eof")
    )
    pattern.name = "eofs"

    years = global_mean_monthly.groupby("time.year").mean()["year"]
    strength = xr.DataArray(
        Q(np.ones((years.size, 1)), "dimensionless"),
        dims=("year", "eof"),
        coords=dict(year=years, eof=[0]),
        name="principal-components",
    ).transpose("eof", "year")

    return GradientHistory(pattern=pattern, strength=strength, slope=Q(0.0, f"yr / (kt {gas.upper()})"))


def scale_with_emissions(
    emissions: pd.DataFrame, history: GradientHistory, last_historical_year: int, gas: str
) -> xr.Dataset:
    """
    Create the latitudinal gradient by scaling its first principal component with emissions

    If there are other principal components, they are kept constant.

    Parameters
    ----------
    emissions
        Annual emissions

    history
        Historical latitudinal gradient

    last_historical_year
        Last year of the historical concentrations

    gas
        Gas

    Returns
    -------
    :
        Spatial patterns (EOFs) and their monthly principal components
    """
    # Change in emissions since the last historical year, in mass units
    mass_emissions = get_mass_emissions(emissions, gas)
    delta_emissions = to_data_array(
        mass_emissions.loc[:, last_historical_year:].subtract(mass_emissions[last_historical_year], axis="rows")
    )

    first, *others = (history.strength.isel(eof=i) for i in range(history.strength["eof"].size))
    extended = [
        delta_emissions * history.slope + first.sel(year=last_historical_year).data,
        *(_keep_constant(other, delta_emissions, last_historical_year) for other in others),
    ]
    monthly = xr.concat(
        [
            interpolate_to_monthly(
                annual,
                last_historical_year=last_historical_year,
                get_wall_control_points=get_wall_control_points_y_cubic,
                rtol=1e-3,
            ).assign_coords(eof=eof)
            for eof, annual in zip(history.strength["eof"].values, extended)
        ],
        dim="eof",
    )
    monthly.name = "principal-components-monthly"
    monthly.attrs["description"] = "principal component values on a monthly timestep"

    return xr.merge(
        [history.pattern, monthly.pint.to("dimensionless")],
        combine_attrs="drop_conflicts",
    ).pint.dequantify()


def _keep_constant(strength: xr.DataArray, like: xr.DataArray, last_historical_year: int) -> xr.DataArray:
    """
    Keep the strength of a pattern constant after the last historical year, with the scenarios and years of `like`

    [TODO: fix in future iterations, make sure the last years coincide]
    Like in the original workflow, years after the last historical year that are in the historical data keep their
    historical value (see diagnostics/README_exceptions.md).
    """
    historical = strength.drop_vars("eof").pint.dequantify()
    extended = historical.reindex(year=like["year"], fill_value=historical.sel(year=last_historical_year).item())

    return extended.expand_dims(scenario=like["scenario"]).pint.quantify(unit_registry=ur)
