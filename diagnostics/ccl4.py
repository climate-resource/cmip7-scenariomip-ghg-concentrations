# ---
# jupyter:
#   jupytext:
#     text_representation:
#       extension: .py
#       format_name: percent
#       format_version: '1.3'
#       jupytext_version: 1.17.2
#   kernelspec:
#     display_name: Python 3 (ipykernel)
#     language: python
#     name: python3
# ---

# %% [markdown]
# # Diagnostics for ccl4
#
# Reads the intermediate data of a run, one section per step of the workflow.

# %%
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import xarray as xr

from cmip7_scenariomip_ghg_generation.config import REPO_ROOT
from cmip7_scenariomip_ghg_generation.constants import GHG_LIFETIMES
from cmip7_scenariomip_ghg_generation.gridded import create_all_grids
from cmip7_scenariomip_ghg_generation.xarray_helpers import convert_year_month_to_time

# %% [markdown]
# ## Run to look at

# %%
RUN_ID = "cmip7-scenariomip-1.1.0"

# %%
GAS = "ccl4"
INTERIM = REPO_ROOT / "output-bundles" / RUN_ID / "data" / "interim" / GAS

mid_year = pd.read_feather(INTERIM / "wmo-2022-mid-year.feather")
annual_mean = pd.read_feather(INTERIM / "annual-mean.feather")
with_history = pd.read_feather(INTERIM / "annual-mean-with-history.feather")
monthly = xr.load_dataarray(INTERIM / "monthly-mean.nc", use_cftime=True)
seasonality = xr.load_dataarray(INTERIM / "seasonality.nc")
emissions = pd.read_feather(INTERIM / "inverse-emissions.feather")
gradient = xr.load_dataset(INTERIM / "latitudinal-gradient.nc", use_cftime=True)
zonal_monthly = xr.load_dataarray(INTERIM / "zonal-monthly.nc", use_cftime=True)

last_historical_year = annual_mean.columns.min()

# %% [markdown]
# ## Annual mean

# %%
history = with_history.loc[:, :last_historical_year]
unit = annual_mean.index.get_level_values("unit")[0]

# %% [markdown]
# ### Source data, middle of the year

# %%
fig, ax = plt.subplots()
ax.plot(mid_year.columns, mid_year.values.squeeze())
ax.set_title(GAS)
ax.set_ylabel(unit)
ax.grid()
plt.show()

# %% [markdown]
# ### Source data, output and history

# %%
for x_lim in ((2000, 2050), (2000, 2100)):
    fig, ax = plt.subplots()
    ax.plot(mid_year.columns, mid_year.values.squeeze(), label="WMO 2022", linewidth=2, alpha=0.5)
    ax.plot(annual_mean.columns, annual_mean.values.squeeze(), label="output", linewidth=2, alpha=0.5)
    ax.plot(history.columns, history.values.squeeze(), label="CMIP7 historical")
    ax.set_xlim(x_lim)
    ax.set_title(GAS)
    ax.set_ylabel(unit)
    ax.grid()
    ax.legend()
    plt.show()

# %% [markdown]
# ## Monthly mean

# %% [markdown]
# ### Annual means, history and projections

# %%
fig, ax = plt.subplots()
ax.plot(with_history.columns, with_history.values.squeeze())
ax.set_title(GAS)
ax.set_ylabel(monthly.attrs["units"])
ax.grid()
plt.show()

# %% [markdown]
# ### Monthly means around the end of the historical period

# %%
fig, ax = plt.subplots()
years = np.arange(last_historical_year - 4, last_historical_year + 5)
monthly.sel(time=monthly["time"].dt.year.isin(years)).plot.line(
    ax=ax, x="time", hue="scenario", marker="o", linestyle="", alpha=0.3
)
ax.grid()
plt.show()

# %% [markdown]
# ### Annual means of the monthly means

# %%
fig, ax = plt.subplots()
monthly.groupby("time.year").mean().plot(ax=ax, hue="scenario")
ax.set_xlim([2000, 2500])
ax.set_xticks(np.arange(2000, 2500 + 1, 50))
ax.tick_params(axis="x", rotation=45)
ax.grid()
plt.show()

# %% [markdown]
# ## Seasonality

# %% [markdown]
# ### Seasonality at selected latitudes, near the start and at the end

# %%
for years in (range(2025, 2030 + 1), seasonality["year"][-5:]):
    fg = convert_year_month_to_time(seasonality.sel(year=years, lat=[-82.5, -22.5, 7.5, 82.5])).plot(
        col="scenario", col_wrap=min(3, seasonality["scenario"].size), hue="lat", alpha=0.5
    )
    for ax in fg.axs.flatten():
        ax.grid()

    plt.show()

# %% [markdown]
# ## Inverse emissions

# %% [markdown]
# ### Emissions

# %%
for unit, df in emissions.groupby("unit"):
    fig, ax = plt.subplots()
    ax.plot(df.columns, df.values.squeeze())
    ax.set_title(GAS)
    ax.set_ylabel(unit)
    ax.grid()
    plt.show()

# %% [markdown]
# ### Emissions run back through the one-box model
#
# The annual steps make this rougher than the inversion itself,
# but the result should still follow the concentrations that went in.

# %%
in_concentration_units = emissions.loc[emissions.index.get_level_values("unit").str.startswith("ppt")]
years = in_concentration_units.columns.values
e = in_concentration_units.values.squeeze()
concentrations = monthly.squeeze("scenario")
tau = GHG_LIFETIMES[GAS].to("yr").m

rerun = np.full(years.size, np.nan)
rerun[0] = concentrations.values[:12].mean()
for i in range(years.size - 1):
    rerun[i + 1] = rerun[i] + e[i] - rerun[i] / tau

# %%
fig, ax = plt.subplots()
ax.plot(years, rerun, label="re-run")
ax.plot(
    concentrations["time"].dt.year + (concentrations["time"].dt.month - 0.5) / 12,
    concentrations.values,
    label="concentrations in",
    alpha=0.5,
)
ax.set_title(GAS)
ax.set_ylabel(monthly.attrs["units"])
ax.grid()
ax.legend()
plt.show()

# %% [markdown]
# ## Latitudinal gradient

# %%
principal_component = gradient["principal-components-monthly"]

# %% [markdown]
# ### Emissions and principal component, annual

# %%
mass_emissions = emissions.loc[emissions.index.get_level_values("unit").str.lower().str.contains(GAS)]

fig, axes = plt.subplots(nrows=2, figsize=(8, 8), sharex=True)
axes[0].plot(mass_emissions.columns, mass_emissions.values.squeeze())
axes[0].set_ylabel(mass_emissions.index.get_level_values("unit")[0])
principal_component.groupby("time.year").mean().plot(ax=axes[1], hue="scenario")
for ax in axes:
    ax.grid()

plt.show()

# %% [markdown]
# ### Principal component, monthly

# %%
fig, axes = plt.subplots(ncols=2, figsize=(10, 4))
for years, ax in (
    (np.arange(last_historical_year + 1, 2500 + 1), axes[0]),
    (np.arange(last_historical_year + 1, last_historical_year + 15), axes[1]),
):
    principal_component.sel(time=principal_component["time"].dt.year.isin(years)).plot(ax=ax, alpha=0.6, hue="scenario")

plt.tight_layout()
plt.show()

# %% [markdown]
# ## Gridded concentrations

# %%
grids = create_all_grids(zonal_monthly)

# %% [markdown]
# ### Latitude and time

# %%
zonal_monthly.plot.pcolormesh(x="time", y="lat", cmap="magma_r", levels=100)
plt.show()

# %%
zonal_monthly.plot.contour(x="time", y="lat", cmap="magma_r", levels=30)
plt.show()

# %% [markdown]
# ### Concentrations at different latitudes

# %%
zonal_monthly.sel(lat=[-87.5, 0, 87.5], method="nearest").plot.line(x="time", hue="lat", alpha=0.4)
plt.axhline(0.0, color="tab:gray", linestyle="--")
plt.show()

# %% [markdown]
# ### Flying carpet

# %%
fig = plt.figure(figsize=(8, 6))
ax = fig.add_subplot(projection="3d")
first_years = zonal_monthly.isel(time=range(0, 200))
first_years = first_years.assign_coords(time=first_years["time"].dt.year + first_years["time"].dt.month / 12)
first_years.plot.surface(x="time", y="lat", ax=ax, cmap="magma_r", levels=30)
ax.view_init(15, -135, 0)
plt.tight_layout()
plt.show()

# %% [markdown]
# ### Global and hemispheric means, monthly

# %%
grids.global_monthly.plot()
plt.show()

# %%
grids.hemispheric_monthly.plot(x="time", hue="lat")
plt.show()

# %% [markdown]
# ### Global and hemispheric means, annual

# %%
grids.global_annual.plot()
plt.show()

# %%
grids.hemispheric_annual.plot(x="time", hue="lat")
plt.show()
