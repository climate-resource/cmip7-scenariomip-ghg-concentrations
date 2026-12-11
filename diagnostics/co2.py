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
# # Diagnostics for co2
#
# The published files for co2 come from MAGICC, harmonised to the historical concentrations.
# The convergence time, the seasonality and the latitudinal gradient differ from the other gases
# (see README_exceptions.md).

# %%
import diagnostic_tools as dt

# %%
RUN_ID = "cmip7-scenariomip-1.1.0"

# %%
interim = dt.load_interim(RUN_ID, gas="co2")

# %%
dt.print_input_data(interim)

# %% [markdown]
# ## MAGICC projections, harmonised to history
#
# MAGICC is run on each scenario's emissions with 600 parameter sets (`pixi run run-magicc`),
# and we use the median over these runs.
# MAGICC's median doesn't exactly continue the historical concentrations, so it is harmonised:
# in the last historical year, the harmonised projection has the same value and gradient as the history,
# then it converges back to MAGICC's median over 15 years
# (gradient-aware harmonisation, adding a cubic to MAGICC's median).

# %%
dt.plot_harmonised_magicc_projection(interim)

# %% [markdown]
# ## Intermediate product: merging historical and future projections
#
# Each scenario has its own projection

# %%
dt.plot_monthly_mean(interim)

# %% [markdown]
# ## Seasonality
#
# For other gases, the seasonality is scaled with the annual mean.
# For co2, it changes with the net primary production (NPP) of plants, which MAGICC calculates for each scenario
# (plants cause most of the seasonal cycle of co2: they take it up as they grow and release it as they decay):
#
# seasonality(latitude, month, year) = fixed part(latitude, month) + pattern(latitude, month) $\times$ strength(year)
#
# - The fixed part and the pattern come from the analysis behind the historical data.
# - Up to 2023, the strength comes from that analysis too. From then on, it changes with each scenario's NPP:
#
#   strength(year) = strength(2023) + slope $\times$ (NPP(year) - NPP(2023))
#
#   with the slope from a regression on 1981-2023 (plotted below).

# %%
dt.plot_npp(interim)

# %%
# Scenario to show: vl, ln, l, ml, m, hl or h
scenario = "m"
dt.plot_seasonality(interim, scenario=scenario)

# %% [markdown]
# ## Latitudinal gradient
#
# For co2, the latitudinal gradient is the sum of two fixed patterns,
# each multiplied by a strength that changes over time:
#
# gradient(latitude, time) = pattern 0(latitude) $\times$ strength 0(time)
# + pattern 1(latitude) $\times$ strength 1(time)
#
# - The patterns (the "EOFs") are fixed shapes across the 12 latitude bands.
#   They come from the analysis behind the historical data and never change.
#   Their area-weighted global means are zero, so the gradient moves gas between latitudes
#   without changing the global mean.
# - Strength 0 starts from its value in the last historical year and changes with each scenario's fossil emissions:
#
#   strength(year) = strength(last historical year)
#   + slope $\times$ (emissions(year) - emissions(last historical year))
#
#   with the slope from a regression on the historical fossil co2 emissions (plotted below).
# - Strength 1 is kept at its value in the last historical year (2022), except in 2023:
#   the historical data goes up to 2023, and its value for that year is used.
#
# The annual values are then interpolated to monthly values that keep the annual means.

# %%
dt.plot_gradient_patterns(interim)

# %%
dt.plot_gradient_regression(interim)

# %%
dt.plot_latitudinal_gradient(interim, emissions="fossil-emissions")

# %% [markdown]
# ## Gridded concentrations

# %%
# Scenario to show: vl, ln, l, ml, m, hl or h
scenario = "m"
dt.plot_gridded(interim, scenario=scenario)

# %% [markdown]
# ## Potential bugs
#
# One detail of the latitudinal gradient looks unintended (see README_exceptions.md).
# It comes from the original workflow, and is kept so that the results stay identical to it.
# The plots and table below show what would change without it.
# The global mean would stay the same.

# %% [markdown]
# ### Strength of pattern 1 jumps in 2023
#
# The strength of pattern 1 is meant to keep its value of the last historical year (2022).
# But the historical data of the patterns goes up to 2023, one year further than the concentrations.
# In 2023, the value from that data is used, and from 2024 on, the one of 2022 again.
#
# The interpolation to monthly values turns this jump into a wobble that lasts a few years.

# %%
dt.plot_second_pattern_jump(interim)
