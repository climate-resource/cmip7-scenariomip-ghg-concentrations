"""
Tools for looking at the intermediate data of a run

Used by the notebooks in this folder (one per gas).
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import cftime
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import xarray as xr

from cmip7_scenariomip_ghg_generation import western_et_al_2024, wmo_2022
from cmip7_scenariomip_ghg_generation.config import REPO_ROOT, Download, LocalInput, interim_dir, load_config
from cmip7_scenariomip_ghg_generation.constants import GHG_LIFETIMES
from cmip7_scenariomip_ghg_generation.generate import HISTORICAL_FILE_PATTERN
from cmip7_scenariomip_ghg_generation.gridded import create_all_grids
from cmip7_scenariomip_ghg_generation.inputs import download_path
from cmip7_scenariomip_ghg_generation.inverse_emissions import get_mass_emissions
from cmip7_scenariomip_ghg_generation.xarray_helpers import MONTHS_PER_YEAR, convert_year_month_to_time


@dataclass(frozen=True)
class Interim:
    """Intermediate data of a gas"""

    gas: str
    """Gas"""

    bundle: Path
    """Output folder of the run"""

    @property
    def folder(self) -> Path:
        """Folder with the data"""
        return interim_dir(self.bundle, self.gas)

    def load_table(self, name: str) -> pd.DataFrame:
        """Load annual data, with years as columns"""
        return pd.read_feather(self.folder / f"{name}.feather")

    def load_dataset(self, name: str) -> xr.Dataset:
        """Load gridded or monthly data"""
        return xr.load_dataset(self.folder / f"{name}.nc", use_cftime=True)

    def load_array(self, name: str) -> xr.DataArray:
        """Load gridded or monthly data with only one variable"""
        return xr.load_dataarray(self.folder / f"{name}.nc", use_cftime=True)


def load_interim(run_id: str, gas: str) -> Interim:
    """
    Get access to the intermediate data of a run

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
    return Interim(gas=gas, bundle=REPO_ROOT / "output-bundles" / run_id)


def print_input_data(interim: Interim) -> None:
    """
    Print which input data the run used for the gas

    Parameters
    ----------
    interim
        Intermediate data
    """
    config = load_config(interim.bundle / "config.toml")
    group = wmo_2022 if interim.gas in wmo_2022.GASES else western_et_al_2024

    print(f"input data: {group.INPUT_DESCRIPTION}")
    _print_location(getattr(config.inputs, group.INPUT), config.run.downloads, interim.gas)

    print("historical projection: ", end="")
    if interim.gas in wmo_2022.GASES_WITHOUT_HISTORY:
        print(f"none, zero before the input data starts ({interim.gas} has no CMIP7 historical data)")
    else:
        print("CMIP7 historical projection")
        _print_location(config.inputs.historical_concentrations, config.run.downloads, interim.gas)


def _print_location(source: LocalInput | Download, downloads: Path, gas: str) -> None:
    """Print where an input is (with `{gas}` replaced by the gas)"""
    if isinstance(source, LocalInput):
        pattern = HISTORICAL_FILE_PATTERN.format(gas=gas)
        is_folder = source.path.is_dir()
        print(f"file: {_relative(source.path)}" + (f" (the file matching {pattern})" if is_folder else ""))
    else:
        url = source.url.replace("{gas}", gas)
        print(f"file: {_relative(download_path(url, downloads))}")
        print(f"downloaded from: {url}")


def _relative(path: Path) -> Path:
    """Get a path relative to the repository, if it is in it"""
    return path.relative_to(REPO_ROOT) if path.is_relative_to(REPO_ROOT) else path


def _units(df: pd.DataFrame) -> str:
    """Get the units of annual data"""
    return df.index.get_level_values("unit")[0]


def _mark_present_day(ax: plt.Axes, x: Any, label: str) -> None:
    """Draw a dotted vertical line, labelled at the top"""
    ax.axvline(x, color="gray", linestyle=":")
    ax.text(x, 1.0, f" {label}", transform=ax.get_xaxis_transform(), va="top", color="gray")


def _end_of_year(year: int) -> cftime.DatetimeGregorian:
    """Get the end of a year, for plots with a time axis"""
    return cftime.DatetimeGregorian(year + 1, 1, 1)


def _last_historical_year(interim: Interim) -> int:
    """Get the last historical year"""
    return int(interim.load_table("annual-mean").columns.min())


def _plot_annual(
    lines: dict[str, pd.DataFrame],
    title: str,
    x_lim: tuple[int, int] | None = None,
    marked_years: tuple[int, ...] = (),
) -> None:
    """Plot annual data, one line per entry in `lines`, with dotted vertical lines at `marked_years`"""
    fig, ax = plt.subplots()
    for label, df in lines.items():
        ax.plot(df.columns, df.values.squeeze(), label=label, alpha=0.7)

    if x_lim is not None:
        ax.set_xlim(x_lim)
    if len(lines) > 1:
        ax.legend()

    for year in marked_years:
        _mark_present_day(ax, year, str(year))

    ax.set_title(title)
    ax.set_ylabel(_units(next(iter(lines.values()))))
    ax.grid()
    plt.show()


def plot_annual_mean(interim: Interim) -> None:
    """
    Plot the annual means: input data, output and historical projection

    Parameters
    ----------
    interim
        Intermediate data
    """
    mid_year = interim.load_table("mid-year")
    annual_mean = interim.load_table("annual-mean")
    history = interim.load_table("annual-mean-with-history").loc[:, : annual_mean.columns.min()]

    last_historical_year = int(annual_mean.columns.min())

    _plot_annual({"input data": mid_year}, f"{interim.gas}, input data", marked_years=(int(mid_year.columns.min()),))
    for x_lim in ((2000, 2050), (2000, 2100)):
        _plot_annual(
            {
                "input data": mid_year,
                "output": annual_mean,
                "historical projection": history,
            },
            interim.gas,
            x_lim=x_lim,
            marked_years=(last_historical_year,),
        )


def plot_monthly_mean(interim: Interim) -> None:
    """
    Plot the annual means (history merged with projection) and the monthly means made from them

    Parameters
    ----------
    interim
        Intermediate data
    """
    monthly = interim.load_array("monthly-mean")
    last_historical_year = interim.load_table("annual-mean").columns.min()

    _plot_annual(
        {"": interim.load_table("annual-mean-with-history")},
        f"{interim.gas}, history and projections",
        marked_years=(int(last_historical_year),),
    )

    fig, ax = plt.subplots()
    years = np.arange(last_historical_year - 4, last_historical_year + 5)
    monthly.sel(time=monthly["time"].dt.year.isin(years)).plot.line(
        ax=ax, x="time", hue="scenario", marker="o", linestyle="", alpha=0.3
    )
    # The historical data ends with the end of the last historical year
    end_of_history = cftime.DatetimeGregorian(int(last_historical_year) + 1, 1, 1)
    ax.axvline(end_of_history, color="gray", linestyle=":")
    ax.text(
        end_of_history,
        1.0,
        f" end of {last_historical_year}",
        transform=ax.get_xaxis_transform(),
        va="top",
        color="gray",
    )
    ax.set_title("Monthly means around the end of the historical period")
    ax.grid()
    plt.show()


def plot_seasonality(interim: Interim) -> None:
    """
    Plot the seasonality at selected latitudes

    First as time series near the start and at the end,
    then as 10-year averages by month, from the last historical year to just after 2100.

    Parameters
    ----------
    interim
        Intermediate data
    """
    seasonality = interim.load_array("seasonality")
    latitudes = [-82.5, -22.5, 7.5, 82.5]
    for years in (range(2025, 2030 + 1), seasonality["year"][-5:]):
        fg = convert_year_month_to_time(seasonality.sel(year=years, lat=latitudes)).plot(
            col="scenario", col_wrap=min(3, seasonality["scenario"].size), hue="lat", alpha=0.5
        )
        for ax in fg.axs.flatten():
            ax.grid()

        plt.show()

    first_year = int(seasonality["year"].min())
    # Up to the first decade that starts after 2100
    decades = range(first_year, 2100 + 10, 10)
    colours = plt.get_cmap("viridis")(np.linspace(0, 1, len(decades)))
    fig, axes = plt.subplots(2, 2, figsize=(10, 7), sharex=True, constrained_layout=True)
    for lat, ax in zip(latitudes, axes.flat):
        for start, colour in zip(decades, colours):
            decade = seasonality.sel(lat=lat, year=slice(start, start + 9)).mean("year").squeeze("scenario")
            ax.plot(decade["month"], decade.values, color=colour, label=f"{start}-{start + 9}")

        ax.axhline(0.0, color="gray", linewidth=0.5)
        ax.set_title(f"lat {lat}")
        ax.set_xticks(range(1, MONTHS_PER_YEAR + 1))
        ax.set_ylabel(seasonality.attrs["units"])
        ax.grid()

    for ax in axes[-1]:
        ax.set_xlabel("month")

    axes[0, 1].legend(title="10-year average", fontsize="small", loc="upper left", bbox_to_anchor=(1.02, 1))
    fig.suptitle(f"{interim.gas}, seasonality by month")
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
    emissions = interim.load_table("inverse-emissions")
    concentrations = interim.load_array("monthly-mean").squeeze("scenario")
    concentration_units = concentrations.attrs["units"]
    last_historical_year = _last_historical_year(interim)

    for _, df in emissions.groupby("unit"):
        _plot_annual({"": df}, f"{interim.gas}, inverse emissions", marked_years=(last_historical_year,))

    is_concentration = emissions.index.get_level_values("unit").str.startswith(concentration_units)
    in_concentration_units = emissions.loc[is_concentration].squeeze()
    lifetime = GHG_LIFETIMES[interim.gas].to("yr").m

    rerun = [concentrations.values[:MONTHS_PER_YEAR].mean()]
    for emissions_year in in_concentration_units.values[:-1]:
        rerun.append(rerun[-1] + emissions_year - rerun[-1] / lifetime)

    fig, ax = plt.subplots(figsize=(8, 6), constrained_layout=True)
    ax.plot(in_concentration_units.index, rerun, label="concentrations regenerated from emissions")
    ax.plot(
        concentrations["time"].dt.year + (concentrations["time"].dt.month - 0.5) / MONTHS_PER_YEAR,
        concentrations.values,
        label="original concentrations",
        alpha=0.5,
    )
    _mark_present_day(ax, last_historical_year + 1, f"end of {last_historical_year}")
    ax.set_title(f"{interim.gas}\nsanity check: emissions run back through a one-box model")
    ax.set_ylabel(concentration_units)
    ax.grid()
    # Below the plot, so it never hides the lines
    ax.legend(loc="upper center", bbox_to_anchor=(0.5, -0.08))
    plt.show()


def plot_latitudinal_gradient(interim: Interim) -> None:
    """
    Plot the principal component of the latitudinal gradient, and the emissions it is scaled with

    Parameters
    ----------
    interim
        Intermediate data
    """
    mass_emissions = get_mass_emissions(interim.load_table("inverse-emissions"), interim.gas)
    principal_component = interim.load_dataset("latitudinal-gradient")["principal-components-monthly"]

    fig, axes = plt.subplots(nrows=2, figsize=(8, 8), sharex=True)
    axes[0].plot(mass_emissions.columns, mass_emissions.values.squeeze())
    axes[0].set_ylabel(_units(mass_emissions))
    principal_component.groupby("time.year").mean().plot(ax=axes[1], hue="scenario")
    axes[0].set_title(f"{interim.gas}, inverse emissions")
    axes[1].set_title("strength of latitudinal gradient, annual means")
    axes[1].set_ylabel("strength (dimensionless)")
    last_historical_year = _last_historical_year(interim)
    for ax in axes:
        _mark_present_day(ax, last_historical_year, str(last_historical_year))
        ax.grid()

    plt.show()

    fig, axes = plt.subplots(ncols=2, figsize=(10, 4))
    first_year = int(principal_component["time"].dt.year.min()) + 1
    for last_year, ax in zip((2500, first_year + 13), axes):
        years = np.arange(first_year, last_year + 1)
        principal_component.sel(time=principal_component["time"].dt.year.isin(years)).plot(
            ax=ax, alpha=0.6, hue="scenario"
        )
        ax.set_title(f"strength, monthly, {first_year}-{last_year}")
        ax.set_ylabel("strength (dimensionless)")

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
    zonal = interim.load_array("zonal-monthly")
    last_historical_year = _last_historical_year(interim)

    def mark(ax: plt.Axes) -> None:
        _mark_present_day(ax, _end_of_year(last_historical_year), f"end of {last_historical_year}")

    zonal.plot.pcolormesh(x="time", y="lat", cmap="magma_r", levels=100)
    plt.title(f"{interim.gas}, monthly concentrations by latitude")
    mark(plt.gca())
    plt.show()

    zonal.sel(lat=[-87.5, 0, 87.5], method="nearest").plot.line(x="time", hue="lat", alpha=0.4)
    plt.axhline(0.0, color="tab:gray", linestyle="--")
    plt.title(f"{interim.gas}, monthly concentrations at three latitudes")
    mark(plt.gca())
    plt.show()

    # Carpet plot: the first 200 months as a surface, with latitude and time on the floor
    fig = plt.figure(figsize=(8, 6))
    ax = fig.add_subplot(projection="3d")
    first_months = zonal.isel(time=range(0, 200))
    first_months = first_months.assign_coords(
        time=first_months["time"].dt.year + first_months["time"].dt.month / MONTHS_PER_YEAR
    )
    first_months.plot.surface(x="time", y="lat", ax=ax, cmap="magma_r", levels=30)
    ax.view_init(15, -135, 0)
    ax.set_title(f"{interim.gas}, carpet plot (first 200 months)")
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
        mark(plt.gca())
        plt.title(title)
        plt.show()
