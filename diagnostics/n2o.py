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
# # Diagnostics for n2o
#
# The published files for n2o come from MAGICC, harmonised to the historical concentrations.
# The convergence time and the latitudinal gradient differ from the other gases (see README_exceptions.md).

# %%
import diagnostic_tools as dt

# %%
RUN_ID = "cmip7-scenariomip-1.1.0"

# %%
interim = dt.load_interim(RUN_ID, gas="n2o")

# %%
dt.print_input_data(interim)

# %% [markdown]
# ## MAGICC projections, harmonised to history
#
# MAGICC is run on each scenario's emissions with 600 parameter sets (`pixi run run-magicc`),
# and we use the median over these runs.
# MAGICC's median doesn't exactly continue the historical concentrations, so it is harmonised:
# in the last historical year, the harmonised projection has the same value and gradient as the history,
# then it converges back to MAGICC's median over 75 years
# (gradient-aware harmonisation, adding a cubic to MAGICC's median).

# %% [markdown]
# The 75 years choice is due to the fact that the usual 3 lifetimes would mean for N2O more than 300 years.

# %%
dt.plot_harmonised_magicc_projection(interim)

# %% [markdown]
# there is a noticeable bump before harmonization: it's possible that MAGICC grows too slowly, 
# and we should look into whether MAGICC is using data only up to 2015 and then runinng only on emissions. 
# See below for more details.

# %% [markdown]
# ## Intermediate product: merging historical and future projections
#
# Each scenario has its own projection

# %%
dt.plot_monthly_mean(interim)

# %% [markdown]
# ## Seasonality

# %%
# Scenario to show: vl, ln, l, ml, m, hl or h
scenario = "m"
dt.plot_seasonality(interim, scenario=scenario)

# %% [markdown]
# ## Latitudinal gradient
#
# For n2o, the latitudinal gradient is the sum of two fixed patterns,
# each multiplied by a strength that changes over time:
#
# gradient(latitude, time) = pattern 0(latitude) $\times$ strength 0(time)
# + pattern 1(latitude) $\times$ strength 1(time)
#
# - The patterns (the "EOFs") are fixed shapes across the 12 latitude bands.
#   They come from the analysis behind the historical data and never change.
#   Their area-weighted global means are zero, so the gradient moves gas between latitudes
#   without changing the global mean.
# - Strength 0 starts from its value in the last historical year and changes with each scenario's emissions:
#
#   strength(year) = strength(last historical year)
#   + slope $\times$ (emissions(year) - emissions(last historical year))
#
#   with the slope from a regression on the historical total n2o emissions (plotted below).
# - Strength 1 is kept at its value in the last historical year (2022), except in 2023:
#   the historical data goes up to 2023, and its value for that year is used.
#
# The annual values are then interpolated to monthly values that keep the annual means.

# %%
dt.plot_gradient_patterns(interim)

# %%
dt.plot_gradient_regression(interim)

# %%
dt.plot_latitudinal_gradient(interim, emissions="scenario-emissions")

# %% [markdown]
# ## Gridded concentrations

# %%
# Scenario to show: vl, ln, l, ml, m, hl or h
scenario = "m"
dt.plot_gridded(interim, scenario=scenario)

# %%

# %%

# %%

# %%

# %%

# %% [markdown]
# ## Potential bugs
#
# Two details of the latitudinal gradient look unintended (see README_exceptions.md).
# Both come from the original workflow, and are kept so that the results stay identical to it.
# The plots and tables below show what would change without them.
# The global mean would stay the same.

# %% [markdown]
# ### Regression starts in 1988 instead of 1990
#
# The strength of pattern 0 is constant before 1990.
# The original workflow means to start the regression where the strength first changes,
# but uses the position in the data (1988) as if it were the year (1990).
# So the regression includes two extra years (red points) in which the strength is still constant.
#
# These two points pull the regression line up at low emissions, and make it steeper.

# %%
dt.plot_regression_start(interim)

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

# %%
