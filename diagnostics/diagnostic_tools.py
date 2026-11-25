"""
Tools for looking at the intermediate data of a run

Used by the notebooks in this folder (one per gas).
"""

from __future__ import annotations

from dataclasses import dataclass

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import xarray as xr

from cmip7_scenariomip_ghg_generation.config import REPO_ROOT
from cmip7_scenariomip_ghg_generation.constants import GHG_LIFETIMES
from cmip7_scenariomip_ghg_generation.gridded import create_all_grids
from cmip7_scenariomip_ghg_generation.xarray_helpers import MONTHS_PER_YEAR, convert_year_month_to_time


@dataclass(frozen=True)
class Interim:
    """Intermediate data of a gas that is based on WMO (2022)"""

    gas: str
    """Gas"""

    mid_year: pd.DataFrame
    """Source data, on the middle of each year"""

    annual_mean: pd.DataFrame
    """Annual means, from the last historical year onwards"""

    with_history: pd.DataFrame
    """Annual means, history and projections"""

    monthly_mean: xr.DataArray
    """Monthly means"""

    seasonality: xr.DataArray
    """Seasonality"""

    emissions: pd.DataFrame
    """Inverse emissions"""

    gradient: xr.Dataset
    """Latitudinal gradient"""

    zonal_monthly: xr.DataArray
    """Monthly means on a 15-degree latitudinal grid"""

    @property
    def units(self) -> str:
        """Units of the concentrations"""
        return self.monthly_mean.attrs["units"]

    @property
    def last_historical_year(self) -> int:
        """Last historical year"""
        return int(self.annual_mean.columns.min())


def load_interim(run_id: str, gas: str) -> Interim:
    """
    Load the intermediate data of a run

    Parameters
    ----------
    run_id
        ID of the run

    gas
        Gas

    Returns
    -------
    :
        Intermediate data
    """
    folder = REPO_ROOT / "output-bundles" / run_id / "data" / "interim" / gas

    return Interim(
        gas=gas,
        mid_year=pd.read_feather(folder / "wmo-2022-mid-year.feather"),
        annual_mean=pd.read_feather(folder / "annual-mean.feather"),
        with_history=pd.read_feather(folder / "annual-mean-with-history.feather"),
        monthly_mean=xr.load_dataarray(folder / "monthly-mean.nc", use_cftime=True),
        seasonality=xr.load_dataarray(folder / "seasonality.nc"),
        emissions=pd.read_feather(folder / "inverse-emissions.feather"),
        gradient=xr.load_dataset(folder / "latitudinal-gradient.nc", use_cftime=True),
        zonal_monthly=xr.load_dataarray(folder / "zonal-monthly.nc", use_cftime=True),
    )


def _plot_annual(lines: dict[str, pd.DataFrame], title: str, units: str, x_lim: tuple[int, int] | None = None) -> None:
    """Plot annual data, one line per entry in `lines`"""
    fig, ax = plt.subplots()
    for label, df in lines.items():
        ax.plot(df.columns, df.values.squeeze(), label=label, alpha=0.7)

    if x_lim is not None:
        ax.set_xlim(x_lim)
    if len(lines) > 1:
        ax.legend()

    ax.set_title(title)
    ax.set_ylabel(units)
    ax.grid()
    plt.show()


def plot_annual_mean(interim: Interim) -> None:
    """
    Plot the annual means: source data, output and history

    Parameters
    ----------
    interim
        Intermediate data
    """
    _plot_annual({"WMO 2022": interim.mid_year}, f"{interim.gas}, source data", interim.units)
    for x_lim in ((2000, 2050), (2000, 2100)):
        _plot_annual(
            {
                "WMO 2022": interim.mid_year,
                "output": interim.annual_mean,
                "CMIP7 historical": interim.with_history.loc[:, : interim.last_historical_year],
            },
            interim.gas,
            interim.units,
            x_lim=x_lim,
        )


def plot_monthly_mean(interim: Interim) -> None:
    """
    Plot the monthly means, and the annual means that they come from

    Parameters
    ----------
    interim
        Intermediate data
    """
    monthly = interim.monthly_mean
    _plot_annual({"": interim.with_history}, f"{interim.gas}, history and projections", interim.units)

    fig, ax = plt.subplots()
    years = np.arange(interim.last_historical_year - 4, interim.last_historical_year + 5)
    monthly.sel(time=monthly["time"].dt.year.isin(years)).plot.line(
        ax=ax, x="time", hue="scenario", marker="o", linestyle="", alpha=0.3
    )
    ax.set_title("Monthly means around the end of the historical period")
    ax.grid()
    plt.show()

    fig, ax = plt.subplots()
    monthly.groupby("time.year").mean().plot(ax=ax, hue="scenario")
    ax.set_xlim([2000, 2500])
    ax.set_xticks(np.arange(2000, 2500 + 1, 50))
    ax.tick_params(axis="x", rotation=45)
    ax.set_title("Annual means of the monthly means")
    ax.grid()
    plt.show()


def plot_seasonality(interim: Interim) -> None:
    """
    Plot the seasonality at selected latitudes, near the start and at the end

    Parameters
    ----------
    interim
        Intermediate data
    """
    seasonality = interim.seasonality
    for years in (range(2025, 2030 + 1), seasonality["year"][-5:]):
        fg = convert_year_month_to_time(seasonality.sel(year=years, lat=[-82.5, -22.5, 7.5, 82.5])).plot(
            col="scenario", col_wrap=min(3, seasonality["scenario"].size), hue="lat", alpha=0.5
        )
        for ax in fg.axs.flatten():
            ax.grid()

        plt.show()


def plot_inverse_emissions(interim: Interim) -> None:
    """
    Plot the inverse emissions, and the concentrations they lead to in a one-box model

    The annual steps make the one-box model used here rougher than the inversion itself,
    but the result should still follow the concentrations that went in.

    Parameters
    ----------
    interim
        Intermediate data
    """
    emissions = interim.emissions
    units = emissions.index.get_level_values("unit")
    for unit, df in emissions.groupby("unit"):
        _plot_annual({"": df}, f"{interim.gas}, inverse emissions", unit)

    in_concentration_units = emissions.loc[units.str.startswith(interim.units)].squeeze()
    concentrations = interim.monthly_mean.squeeze("scenario")
    lifetime = GHG_LIFETIMES[interim.gas].to("yr").m

    rerun = [concentrations.values[:MONTHS_PER_YEAR].mean()]
    for emissions_year in in_concentration_units.values[:-1]:
        rerun.append(rerun[-1] + emissions_year - rerun[-1] / lifetime)

    fig, ax = plt.subplots()
    ax.plot(in_concentration_units.index, rerun, label="re-run")
    ax.plot(
        concentrations["time"].dt.year + (concentrations["time"].dt.month - 0.5) / MONTHS_PER_YEAR,
        concentrations.values,
        label="concentrations in",
        alpha=0.5,
    )
    ax.set_title(f"{interim.gas}, emissions run back through a one-box model")
    ax.set_ylabel(interim.units)
    ax.grid()
    ax.legend()
    plt.show()


def plot_latitudinal_gradient(interim: Interim) -> None:
    """
    Plot the principal component of the latitudinal gradient, and the emissions it is scaled with

    Parameters
    ----------
    interim
        Intermediate data
    """
    emissions = interim.emissions
    mass_emissions = emissions.loc[emissions.index.get_level_values("unit").str.lower().str.contains(interim.gas)]
    principal_component = interim.gradient["principal-components-monthly"]

    fig, axes = plt.subplots(nrows=2, figsize=(8, 8), sharex=True)
    axes[0].plot(mass_emissions.columns, mass_emissions.values.squeeze())
    axes[0].set_ylabel(mass_emissions.index.get_level_values("unit")[0])
    principal_component.groupby("time.year").mean().plot(ax=axes[1], hue="scenario")
    for ax in axes:
        ax.grid()

    plt.show()

    fig, axes = plt.subplots(ncols=2, figsize=(10, 4))
    first_year = interim.last_historical_year + 1
    for last_year, ax in zip((2500, first_year + 13), axes):
        years = np.arange(first_year, last_year + 1)
        principal_component.sel(time=principal_component["time"].dt.year.isin(years)).plot(
            ax=ax, alpha=0.6, hue="scenario"
        )

    plt.tight_layout()
    plt.show()


def plot_gridded(interim: Interim) -> None:
    """
    Plot the gridded concentrations

    Parameters
    ----------
    interim
        Intermediate data
    """
    zonal = interim.zonal_monthly
    zonal.plot.pcolormesh(x="time", y="lat", cmap="magma_r", levels=100)
    plt.show()

    zonal.plot.contour(x="time", y="lat", cmap="magma_r", levels=30)
    plt.show()

    zonal.sel(lat=[-87.5, 0, 87.5], method="nearest").plot.line(x="time", hue="lat", alpha=0.4)
    plt.axhline(0.0, color="tab:gray", linestyle="--")
    plt.show()

    # Flying carpet
    fig = plt.figure(figsize=(8, 6))
    ax = fig.add_subplot(projection="3d")
    first_months = zonal.isel(time=range(0, 200))
    first_months = first_months.assign_coords(
        time=first_months["time"].dt.year + first_months["time"].dt.month / MONTHS_PER_YEAR
    )
    first_months.plot.surface(x="time", y="lat", ax=ax, cmap="magma_r", levels=30)
    ax.view_init(15, -135, 0)
    plt.tight_layout()
    plt.show()

    grids = create_all_grids(zonal)
    for title, data in (
        ("Global mean, monthly", grids.global_monthly),
        ("Hemispheric means, monthly", grids.hemispheric_monthly),
        ("Global mean, annual", grids.global_annual),
        ("Hemispheric means, annual", grids.hemispheric_annual),
    ):
        data.plot.line(x="time")
        plt.title(title)
        plt.show()
