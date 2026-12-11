"""
Tools for looking at the intermediate and output data of a run

Used by the notebooks in this folder.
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

from cmip7_scenariomip_ghg_generation import (
    equivalent_species,
    harmonised_magicc,
    one_box,
    western_et_al_2024,
    wmo_2022,
)
from cmip7_scenariomip_ghg_generation.config import REPO_ROOT, Download, LocalInput, interim_dir, load_config
from cmip7_scenariomip_ghg_generation.constants import (
    EQUIVALENT_SPECIES_COMPONENTS,
    GHG_LIFETIMES,
    GHG_RADIATIVE_EFFICIENCIES,
)
from cmip7_scenariomip_ghg_generation.generate import (
    HISTORICAL_FILE_PATTERN,
    HISTORICAL_MONTHLY_FILE_PATTERN,
    HISTORICAL_MONTHLY_ZONAL_FILE_PATTERN,
)
from cmip7_scenariomip_ghg_generation.gridded import create_all_grids
from cmip7_scenariomip_ghg_generation.inputs import download_path, find_one, get_extracted_archive
from cmip7_scenariomip_ghg_generation.inverse_emissions import get_mass_emissions
from cmip7_scenariomip_ghg_generation.latitudinal_gradient import (
    GASES_SCALED_WITH_FOSSIL_EMISSIONS,
    GASES_WITH_CONSTANT_GRADIENT,
)
from cmip7_scenariomip_ghg_generation.regression import fit_line
from cmip7_scenariomip_ghg_generation.single_projection import LAST_HISTORICAL_YEAR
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


def _select_scenario(data: xr.DataArray, scenario: str | None) -> tuple[xr.DataArray, str]:
    """
    Select the scenario to show, from data with one or several scenarios

    Returns the selected data and text saying which scenario is shown (empty if there is only one)
    """
    if "scenario" not in data.dims:
        return data, ""

    if data["scenario"].size == 1:
        return data.squeeze("scenario"), ""

    if scenario is None:
        msg = f"This gas has one projection per scenario, so choose which to show: {data['scenario'].values}"
        raise ValueError(msg)

    return data.sel(scenario=scenario), f", scenario {scenario}"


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
    group = next(g for g in (wmo_2022, western_et_al_2024, one_box, harmonised_magicc) if interim.gas in g.GASES)
    downloads, gas = config.run.downloads, interim.gas

    print(f"input data: {group.INPUT_DESCRIPTION}")
    _print_location(getattr(config.inputs, group.INPUT), downloads, gas)
    if group is harmonised_magicc:
        uses = (
            "one-box projection and latitudinal gradient"
            if gas in one_box.GASES_FOR_COMPARISON_WITH_MAGICC
            else "latitudinal gradient"
        )
        if gas in GASES_SCALED_WITH_FOSSIL_EMISSIONS:
            print(f"fossil emissions ({uses}): emission scenarios split into fossil and biosphere")
            _print_location(config.inputs.fossil_emissions, downloads, gas)
        else:
            print(f"emissions ({uses}): {one_box.INPUT_DESCRIPTION}")
            _print_location(config.inputs.scenario_emissions, downloads, gas)

    print("historical projection: ", end="")
    if gas in wmo_2022.GASES_WITHOUT_HISTORY:
        print(f"none, zero before the input data starts ({gas} has no CMIP7 historical data)")
    else:
        print("CMIP7 historical projection")
        _print_location(config.inputs.historical_concentrations, downloads, gas, HISTORICAL_FILE_PATTERN)

    if gas in GASES_WITH_CONSTANT_GRADIENT:
        print("latitudinal gradient pattern: CMIP7 historical projection, monthly global means and 15-degree values")
        _print_location(
            config.inputs.historical_concentrations_monthly, downloads, gas, HISTORICAL_MONTHLY_FILE_PATTERN
        )
        _print_location(
            config.inputs.historical_concentrations_monthly_zonal, downloads, gas, HISTORICAL_MONTHLY_ZONAL_FILE_PATTERN
        )


def _print_location(source: LocalInput | Download, downloads: Path, gas: str, pattern: str | None = None) -> None:
    """Print where an input is (with `{gas}` replaced by the gas, and `pattern` used to find it in a folder)"""
    if isinstance(source, LocalInput):
        if not source.path.is_dir():
            print(f"file: {_relative(source.path)}")
        elif pattern is None:
            print(f"folder: {_relative(source.path)}")
        else:
            print(f"file: {_relative(source.path)} (the file matching {pattern.format(gas=gas)})")
    else:
        url = source.url.replace("{gas}", gas)
        print(f"file: {_relative(download_path(url, downloads))}")
        print(f"downloaded from: {url}")


def _relative(path: Path) -> Path:
    """Get a path relative to the repository, if it is in it"""
    return path.relative_to(REPO_ROOT) if path.is_relative_to(REPO_ROOT) else path


SCENARIO_COLOURS = {
    "vl": "#24a4ff",
    "ln": "#4a0daf",
    "l": "#00cc69",
    "ml": "#f5ac00",
    "m": "#ffa9dc",
    "hl": "#8f003b",
    "h": "#700000",
}
"""Colour of each scenario (as in the original workflow's notebooks)"""


def _plot_by_scenario(ax: plt.Axes, data: xr.DataArray, x: str, **kwargs: Any) -> None:
    """Plot data with one line per scenario, in the scenario's colour"""
    for scenario in data["scenario"].values:
        data.sel(scenario=scenario).plot.line(
            ax=ax, x=x, color=SCENARIO_COLOURS.get(str(scenario)), label=str(scenario), **kwargs
        )

    ax.legend(fontsize="small")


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
    if interim.gas in equivalent_species.GASES:
        # Made from gridded concentrations, so there is no projection of annual means
        return LAST_HISTORICAL_YEAR

    return int(interim.load_table("annual-mean").columns.min())


MAX_LINES_LEGEND_INSIDE = 8
"""Maximum number of lines for which the legend goes inside the plot"""


def _plot_annual(
    lines: dict[str, pd.DataFrame],
    title: str,
    x_lim: tuple[int, int] | None = None,
    marked_years: tuple[int, ...] = (),
    dashed: tuple[str, ...] = (),
) -> None:
    """
    Plot annual data, one line per entry in `lines`

    There are dotted vertical lines at `marked_years`, and the entries in `dashed` are dashed.
    """
    fig, ax = plt.subplots()
    for label, df in lines.items():
        linestyle = "--" if label in dashed else "-"
        scenarios = df.index.get_level_values("scenario") if "scenario" in df.index.names else []
        if len(set(scenarios)) > 1:
            # One line per scenario
            for scenario, values in zip(scenarios, df.values):
                name = f"{label}, {scenario}" if label else scenario
                ax.plot(
                    df.columns,
                    values,
                    label=name,
                    color=SCENARIO_COLOURS.get(scenario),
                    linestyle=linestyle,
                    alpha=0.7,
                )
        else:
            ax.plot(df.columns, df.values.squeeze(), label=label, linestyle=linestyle, alpha=0.7)

    if x_lim is not None:
        ax.set_xlim(x_lim)
    n_lines = len(ax.get_lines())
    if n_lines > MAX_LINES_LEGEND_INSIDE:
        # Next to the plot, so it doesn't hide the lines
        ax.legend(fontsize="small", loc="upper left", bbox_to_anchor=(1.02, 1))
    elif n_lines > 1:
        ax.legend(fontsize="small")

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


def _history_until(interim: Interim, year: int) -> pd.DataFrame:
    """Get the historical annual means, up to a year"""
    return interim.load_table("annual-mean-with-history").loc[:, :year].iloc[:1]


def plot_one_box_projection(interim: Interim) -> None:
    """
    Plot the scenario emissions, and the one-box projections made from them

    Parameters
    ----------
    interim
        Intermediate data
    """
    emissions = interim.load_table("scenario-emissions")
    annual_mean = interim.load_table("annual-mean")
    last_historical_year = int(annual_mean.columns.min())
    history = _history_until(interim, last_historical_year)

    _plot_annual(
        {"": emissions}, f"{interim.gas}, input data: scenario emissions", marked_years=(last_historical_year,)
    )
    for x_lim in ((2000, 2100), (2000, 2500)):
        _plot_annual(
            {"historical projection": history, "one-box": annual_mean},
            f"{interim.gas}, one-box projections",
            x_lim=x_lim,
            marked_years=(last_historical_year,),
        )


def plot_harmonised_magicc_projection(interim: Interim) -> None:
    """
    Plot MAGICC's projections (median over all runs), and the projections harmonised to history

    Parameters
    ----------
    interim
        Intermediate data
    """
    median = interim.load_table("magicc-median")
    # Use the CMIP scenario names, as everywhere else
    median = median.reset_index("scenario", drop=True).rename_axis(index={"cmip_scenario_name": "scenario"})
    annual_mean = interim.load_table("annual-mean")
    last_historical_year = int(annual_mean.columns.min())
    history = _history_until(interim, last_historical_year)

    for x_lim in ((2000, 2050), (2000, 2100), (2000, 2500)):
        _plot_annual(
            {"historical projection": history, "MAGICC median": median, "harmonised": annual_mean},
            f"{interim.gas}, MAGICC projections (dashed) and harmonised (solid)",
            x_lim=x_lim,
            marked_years=(last_historical_year,),
            dashed=("MAGICC median",),
        )


def plot_one_box_vs_magicc(interim: Interim) -> None:
    """
    Compare the one-box projections with the harmonised MAGICC projections (which are used)

    Parameters
    ----------
    interim
        Intermediate data
    """
    harmonised = interim.load_table("annual-mean")
    one_box_projection = interim.load_table("one-box-annual-mean").reindex(harmonised.index)
    last_historical_year = int(harmonised.columns.min())
    history = _history_until(interim, last_historical_year)

    for x_lim in ((2000, 2100), (2000, 2500)):
        _plot_annual(
            {"historical projection": history, "harmonised MAGICC": harmonised, "one-box": one_box_projection},
            f"{interim.gas}, harmonised MAGICC (solid) and one-box (dashed)",
            x_lim=x_lim,
            marked_years=(last_historical_year,),
            dashed=("one-box",),
        )

    difference = harmonised - one_box_projection
    _plot_annual(
        {"": difference}, f"{interim.gas}, harmonised MAGICC minus one-box", marked_years=(last_historical_year,)
    )

    years = [y for y in (2050, 2100, 2300, 2500) if y in harmonised.columns]
    print(f"harmonised MAGICC minus one-box ({_units(difference)}):")
    print(difference[years].droplevel(["unit", "ghg"]).to_string(float_format="{:.3g}".format))
    # Where concentrations are small, small differences can be large relative ones
    print("\nharmonised MAGICC minus one-box, relative to one-box (%):")
    print((100 * difference / one_box_projection)[years].droplevel(["unit", "ghg"]).round(1).to_string())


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
    _plot_by_scenario(
        ax, monthly.sel(time=monthly["time"].dt.year.isin(years)), x="time", marker="o", linestyle="", alpha=0.3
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


def plot_seasonality(interim: Interim, scenario: str | None = None) -> None:
    """
    Plot the seasonality at selected latitudes

    First as time series near the start and at the end,
    then as 10-year averages by month, from the last historical year to just after 2100.

    Parameters
    ----------
    interim
        Intermediate data

    scenario
        Scenario to show in the plot by month (only needed if the gas has one projection per scenario)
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
            decade, shown = _select_scenario(
                seasonality.sel(lat=lat, year=slice(start, start + 9)).mean("year"), scenario
            )
            ax.plot(decade["month"], decade.values, color=colour, label=f"{start}-{start + 9}")

        ax.axhline(0.0, color="gray", linewidth=0.5)
        ax.set_title(f"lat {lat}")
        ax.set_xticks(range(1, MONTHS_PER_YEAR + 1))
        ax.set_ylabel(seasonality.attrs["units"])
        ax.grid()

    for ax in axes[-1]:
        ax.set_xlabel("month")

    axes[0, 1].legend(title="10-year average", fontsize="small", loc="upper left", bbox_to_anchor=(1.02, 1))
    fig.suptitle(f"{interim.gas}, seasonality by month{shown}")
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


def _load_gradient_emissions(interim: Interim) -> pd.DataFrame:
    """Load the emissions the latitudinal gradient is scaled with, for gases with two patterns"""
    name = "fossil-emissions" if interim.gas in GASES_SCALED_WITH_FOSSIL_EMISSIONS else "scenario-emissions"

    return get_mass_emissions(interim.load_table(name), interim.gas)


def plot_gradient_regression(interim: Interim) -> None:
    """
    Plot the regression of the latitudinal gradient's strength (first pattern) against historical emissions

    Parameters
    ----------
    interim
        Intermediate data
    """
    data = interim.load_table("latitudinal-gradient-regression")
    unit = _units(_load_gradient_emissions(interim))
    _plot_regression(data, f"{interim.gas}, regression for latitudinal gradient", "emissions", unit)


def _plot_regression(data: pd.DataFrame, title: str, x_name: str, x_unit: str) -> None:
    """Plot a regression of the strength of a pattern, with the x values in the first column and years as index"""
    slope, intercept = fit_line(data)
    x = data.iloc[:, 0]

    fig, ax = plt.subplots()
    points = ax.scatter(x, data["strength"], c=data.index, cmap="viridis", label="historical")
    ends = np.array([x.min(), x.max()])
    ax.plot(ends, slope * ends + intercept, color="tab:orange", label="regression")
    fig.colorbar(points, label="year")
    ax.set_xlabel(f"{x_name} ({x_unit})")
    ax.set_ylabel("strength of pattern (dimensionless)")
    ax.set_title(f"{title}, {data.index.min()}-{data.index.max()}")
    ax.legend(fontsize="small")
    ax.grid()
    plt.show()
    r_squared = np.corrcoef(x, data["strength"])[0, 1] ** 2
    print(f"slope: {slope:.4g} per {x_unit}, intercept: {intercept:.4g}, R²: {r_squared:.2f}")


def plot_npp(interim: Interim) -> None:
    """
    Plot the net primary production (NPP) the seasonality is scaled with, and the regression used for this

    Parameters
    ----------
    interim
        Intermediate data
    """
    npp = interim.load_table("magicc-npp")
    last_historical_year = _last_historical_year(interim)
    for x_lim in ((1980, 2100), (1980, 2500)):
        _plot_annual(
            {"": npp},
            f"{interim.gas}, MAGICC's net primary production (median)",
            x_lim=x_lim,
            marked_years=(last_historical_year,),
        )

    _plot_regression(
        interim.load_table("seasonality-regression"), f"{interim.gas}, regression for seasonality", "NPP", _units(npp)
    )


def plot_gradient_patterns(interim: Interim) -> None:
    """
    Plot the patterns (EOFs) of the latitudinal gradient

    Parameters
    ----------
    interim
        Intermediate data
    """
    patterns = interim.load_dataset("latitudinal-gradient")["eofs"]
    fig, ax = plt.subplots()
    for eof in patterns["eof"].values:
        ax.plot(patterns["lat"], patterns.sel(eof=eof), marker="o", label=f"pattern {eof}")

    ax.axhline(0.0, color="gray", linewidth=0.5)
    ax.set_xlabel("latitude")
    ax.set_ylabel(patterns.attrs["units"])
    ax.set_title(f"{interim.gas}, patterns of the latitudinal gradient")
    ax.legend(fontsize="small")
    ax.grid()
    plt.show()


def _load_historical_strengths(interim: Interim) -> xr.DataArray:
    """Load the historical strengths of the latitudinal gradient's patterns, by year"""
    config = load_config(interim.bundle / "config.toml")
    folder = get_extracted_archive(config.inputs.historical_interim, config.run.downloads)
    pieces = xr.load_dataset(find_one(folder, f"{interim.gas}_allyears-lat-gradient-eofs-pcs.nc"))

    return pieces["principal-components"]


def plot_regression_start(interim: Interim) -> None:
    """
    Show what changes if the regression starts in the year in which the strength of the first pattern first changes

    Only for gases with two patterns, see README_exceptions.md.

    Parameters
    ----------
    interim
        Intermediate data
    """
    data = interim.load_table("latitudinal-gradient-regression")
    emissions_with_unit = _load_gradient_emissions(interim)
    emissions = emissions_with_unit.droplevel(["unit", "variable"])
    pattern = interim.load_dataset("latitudinal-gradient")["eofs"].sel(eof=0)
    last_historical_year = _last_historical_year(interim)
    strength = _load_historical_strengths(interim).sel(eof=0).to_series()

    used_start = int(data.index.min())
    change = strength.diff().iloc[1:]
    first_change = int(change.index[change != 0.0][0])

    print(f"first change in strength: {first_change}, regression starts in: {used_start}\n")
    around = strength.loc[min(used_start, first_change) - 2 : max(used_start, first_change) + 2]
    print(
        pd.DataFrame(
            {"strength of pattern 0": around, "in regression": ["yes" if y >= used_start else "" for y in around.index]}
        ).to_string(float_format="{:.3f}".format)
    )

    # Years before the one in which the strength first changes
    is_extra = data.index < first_change
    used, corrected = fit_line(data), fit_line(data.loc[first_change:])
    x = np.array([data["emissions"].min(), data["emissions"].max()])

    fig, ax = plt.subplots()
    ax.scatter(data.loc[~is_extra, "emissions"], data.loc[~is_extra, "strength"], color="gray", label="historical")
    ax.scatter(
        data.loc[is_extra, "emissions"], data.loc[is_extra, "strength"], color="tab:red", label="years before change"
    )
    for start, (slope, intercept), colour in ((used_start, used, "tab:orange"), (first_change, corrected, "tab:blue")):
        ax.plot(x, slope * x + intercept, color=colour, label=f"starting in {start}, slope {slope:.3g}")

    ax.set_xlabel(f"emissions ({_units(emissions_with_unit)})")
    ax.set_ylabel("strength of pattern 0 (dimensionless)")
    ax.set_title(f"{interim.gas}, regression with and without the extra years")
    ax.legend(fontsize="small")
    ax.grid()
    plt.show()

    print(f"change in slope: {100 * (corrected[0] / used[0] - 1):.1f}%\n")

    delta_emissions = emissions.subtract(emissions[last_historical_year], axis="rows")
    delta_strength = delta_emissions * (corrected[0] - used[0])
    years = [2050, 2100, 2300, 2500]
    print(f"largest change in the gradient at any latitude ({pattern.attrs['units']}):")
    print((delta_strength[years].abs() * float(np.abs(pattern).max())).to_string(float_format="{:.3f}".format))

    fig, ax = plt.subplots()
    for scenario, value in delta_strength[2100].items():
        ax.plot(pattern["lat"], pattern * value, marker="o", color=SCENARIO_COLOURS.get(scenario), label=scenario)

    ax.axhline(0.0, color="gray", linewidth=0.5)
    ax.set_xlabel("latitude")
    ax.set_ylabel(pattern.attrs["units"])
    ax.set_title(f"{interim.gas}, change in gradient in 2100 if starting in {first_change}")
    ax.legend(fontsize="small")
    ax.grid()
    plt.show()


def plot_second_pattern_jump(interim: Interim) -> None:
    """
    Show what changes if the strength of the second pattern is constant from the last historical year on

    Only for gases with two patterns, see README_exceptions.md.

    Parameters
    ----------
    interim
        Intermediate data
    """
    gradient = interim.load_dataset("latitudinal-gradient").sel(eof=1)
    # All scenarios have the same strength of the second pattern
    monthly = gradient["principal-components-monthly"].isel(scenario=0)
    pattern = gradient["eofs"]
    last_historical_year = _last_historical_year(interim)
    historical = _load_historical_strengths(interim).sel(eof=1).to_series()
    constant = historical[last_historical_year]

    annual = monthly.groupby("time.year").mean().to_series()
    years = range(last_historical_year - 2, last_historical_year + 5)
    print(
        pd.DataFrame(
            {
                "historical data": historical.reindex(years),
                "used": annual.reindex(years),
                "if constant": pd.Series(constant, index=range(last_historical_year, years[-1] + 1)).reindex(years),
            }
        ).to_string(float_format="{:.3f}".format, na_rep="")
    )

    monthly = monthly.sel(time=monthly["time"].dt.year <= last_historical_year + 6)
    time = monthly["time"].dt.year + (monthly["time"].dt.month - 0.5) / MONTHS_PER_YEAR
    change = constant - monthly

    fig, axes = plt.subplots(nrows=2, figsize=(8, 8), sharex=True)
    axes[0].plot(time, monthly, color="tab:orange", label="used, monthly")
    shown = annual.loc[: last_historical_year + 6]
    axes[0].scatter(shown.index + 0.5, shown, color="tab:orange", label="used, annual mean")
    axes[0].axhline(constant, color="tab:blue", label=f"if constant from {last_historical_year} on")
    axes[0].set_ylabel("strength of pattern 1 (dimensionless)")
    axes[0].set_title(f"{interim.gas}, strength of pattern 1")
    for lat, colour in zip((-82.5, -7.5, 82.5), ("tab:green", "tab:purple", "tab:red")):
        axes[1].plot(time, change * pattern.sel(lat=lat), color=colour, label=f"lat {lat}")

    axes[1].set_ylabel(pattern.attrs["units"])
    axes[1].set_title(f"change in gradient if constant from {last_historical_year} on")
    for ax in axes:
        # The historical data ends with the end of the last historical year
        _mark_present_day(ax, last_historical_year + 1, f"end of {last_historical_year}")
        ax.legend(fontsize="small")
        ax.grid()

    plt.show()

    largest = np.abs(change * pattern)
    when = largest.isel(largest.argmax(["time", "lat"]))
    print(
        f"largest change: {float(when):.3f} {pattern.attrs['units']}, at latitude {float(when['lat'])} "
        f"in {when['time'].item().strftime('%B %Y')}"
    )


def plot_latitudinal_gradient(interim: Interim, emissions: str = "inverse-emissions") -> None:
    """
    Plot the principal components of the latitudinal gradient, and the emissions the first is scaled with

    Parameters
    ----------
    interim
        Intermediate data

    emissions
        Name of the intermediate data with the emissions the gradient is scaled with
    """
    mass_emissions = get_mass_emissions(interim.load_table(emissions), interim.gas)
    strengths = interim.load_dataset("latitudinal-gradient")["principal-components-monthly"]
    if "eof" not in strengths.dims:
        # Runs made before gases with two patterns were added
        strengths = strengths.expand_dims(eof=[0])

    eofs = strengths["eof"].values
    names = [f", pattern {eof}" if eofs.size > 1 else "" for eof in eofs]

    fig, axes = plt.subplots(nrows=1 + eofs.size, figsize=(8, 4 * (1 + eofs.size)), sharex=True)
    for scenario, values in zip(mass_emissions.index.get_level_values("scenario"), mass_emissions.values):
        axes[0].plot(mass_emissions.columns, values, color=SCENARIO_COLOURS.get(scenario), label=scenario)
    axes[0].set_ylabel(_units(mass_emissions))
    axes[0].set_title(f"{interim.gas}, {emissions.replace('-', ' ')}")
    for ax, eof, name in zip(axes[1:], eofs, names):
        _plot_by_scenario(ax, strengths.sel(eof=eof).groupby("time.year").mean(), x="year")
        ax.set_title(f"strength of latitudinal gradient{name}, annual means")
        ax.set_ylabel("strength (dimensionless)")

    last_historical_year = _last_historical_year(interim)
    for ax in axes:
        _mark_present_day(ax, last_historical_year, str(last_historical_year))
        ax.grid()

    plt.show()

    fig, axes = plt.subplots(nrows=eofs.size, ncols=2, figsize=(10, 4 * eofs.size), squeeze=False)
    first_year = int(strengths["time"].dt.year.min()) + 1
    for row, eof, name in zip(axes, eofs, names):
        for last_year, ax in zip((2500, first_year + 13), row):
            years = np.arange(first_year, last_year + 1)
            strength = strengths.sel(eof=eof, time=strengths["time"].dt.year.isin(years))
            _plot_by_scenario(ax, strength, x="time", alpha=0.6)
            ax.set_title(f"strength{name}, monthly, {first_year}-{last_year}")
            ax.set_ylabel("strength (dimensionless)")

    plt.tight_layout()
    plt.show()


def print_components(interim: Interim) -> None:
    """
    Print the components of an equivalent species, with their radiative efficiencies

    Parameters
    ----------
    interim
        Intermediate data
    """
    reference = equivalent_species.get_reference_gas(interim.gas)
    efficiencies = pd.Series(
        {
            gas: GHG_RADIATIVE_EFFICIENCIES[gas].to("W / m^2 / ppb").m
            for gas in EQUIVALENT_SPECIES_COMPONENTS[interim.gas]
        }
    )
    print(f"{interim.gas}: {efficiencies.size} components, expressed as concentration of {reference}\n")
    print(
        pd.DataFrame(
            {
                "radiative efficiency (W / m^2 / ppb)": efficiencies,
                f"weight, relative to {reference}": efficiencies / efficiencies[reference],
            }
        )
        .sort_values(f"weight, relative to {reference}", ascending=False)
        .to_string(float_format="{:.3f}".format)
    )


def plot_contributions(interim: Interim, scenario: str, n_shown: int = 8) -> None:
    """
    Plot how much each component contributes to an equivalent species

    Parameters
    ----------
    interim
        Intermediate data

    scenario
        Scenario to show in the stacked plots and the table

    n_shown
        Number of components to show on their own, the others are added up
    """
    contributions = interim.load_table("contributions")
    last_historical_year = _last_historical_year(interim)

    _plot_annual(
        {"": contributions.groupby(["unit", "scenario"]).sum()},
        f"{interim.gas}, annual global mean",
        x_lim=(last_historical_year, 2500),
    )

    of_scenario = contributions.xs(scenario, level="scenario").droplevel("unit")
    largest = of_scenario.max(axis="columns").nlargest(n_shown).index
    shown = of_scenario.loc[largest]
    others = of_scenario.drop(index=largest)
    if not others.empty:
        shown = pd.concat([shown, others.sum().to_frame(f"{others.shape[0]} others").T])

    for last_year in (2100, 2500):
        fig, ax = plt.subplots()
        part = shown.loc[:, :last_year]
        ax.stackplot(part.columns, part.to_numpy(), labels=part.index, colors=plt.get_cmap("tab20").colors)
        ax.set_xlim(part.columns.min(), last_year)
        ax.set_ylabel(_units(contributions))
        ax.set_title(f"{interim.gas}, contributions of the components, scenario {scenario}")
        # In the same order as in the plot
        handles, labels = ax.get_legend_handles_labels()
        ax.legend(handles[::-1], labels[::-1], fontsize="small", loc="center left", bbox_to_anchor=(1.02, 0.5))
        plt.show()

    years = [last_historical_year, 2050, 2100, 2300, 2500]
    share = 100 * of_scenario[years] / of_scenario[years].sum()
    print(f"share of each component (%), scenario {scenario}:")
    print(share.sort_values(last_historical_year, ascending=False).to_string(float_format="{:.1f}".format))


def plot_gridded(interim: Interim, scenario: str | None = None) -> None:
    """
    Plot the gridded concentrations

    Parameters
    ----------
    interim
        Intermediate data

    scenario
        Scenario to show (only needed if the gas has one projection per scenario)
    """
    zonal, shown = _select_scenario(interim.load_array("zonal-monthly"), scenario)
    last_historical_year = _last_historical_year(interim)

    def mark(ax: plt.Axes) -> None:
        _mark_present_day(ax, _end_of_year(last_historical_year), f"end of {last_historical_year}")

    zonal.plot.pcolormesh(x="time", y="lat", cmap="magma_r", levels=100)
    plt.title(f"{interim.gas}, monthly concentrations by latitude{shown}")
    mark(plt.gca())
    plt.show()

    zonal.sel(lat=[-87.5, 0, 87.5], method="nearest").plot.line(x="time", hue="lat", alpha=0.4)
    plt.axhline(0.0, color="tab:gray", linestyle="--")
    plt.title(f"{interim.gas}, monthly concentrations at three latitudes{shown}")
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
    ax.set_title(f"{interim.gas}, carpet plot (first 200 months){shown}")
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
        plt.title(f"{interim.gas}, {title.lower()}{shown}")
        plt.show()
