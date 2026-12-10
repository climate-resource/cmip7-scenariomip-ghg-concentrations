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
# # Diagnostics for hfc365mfc
#
# The published files for hfc365mfc come from MAGICC, harmonised to the historical concentrations.
# The gas is also projected with the one-box model, only to compare the two methods
# (see README_exceptions.md).

# %%
import diagnostic_tools as dt

# %%
RUN_ID = "cmip7-scenariomip-1.1.0"

# %%
interim = dt.load_interim(RUN_ID, gas="hfc365mfc")

# %%
dt.print_input_data(interim)

# %% [markdown]
# ## One-box projections (only for comparison)
#
# Each scenario's concentrations are projected from its emissions with a one-box model,
# in which the gas is emitted into one well-mixed box and decays with its lifetime:
#
# $$\frac{dC}{dt} = \alpha E - \frac{C}{\tau}$$
#
# where $C$ is the concentration, $E$ the emissions (in mass units per year),
# $\alpha$ the factor that converts mass into concentration and $\tau$ the lifetime.
# Each scenario starts from the historical concentration in the last historical year.

# %%
dt.plot_one_box_projection(interim)

# %% [markdown]
# ## MAGICC projections, harmonised to history
#
# MAGICC is run on each scenario's emissions with 600 parameter sets (`pixi run run-magicc`),
# and we use the median over these runs.
# MAGICC's median doesn't exactly continue the historical concentrations, so it is harmonised:
# in the last historical year, the harmonised projection has the same value and gradient as the history,
# then it converges back to MAGICC's median over 3 lifetimes of the gas
# (gradient-aware harmonisation, adding a cubic to MAGICC's median).

# %%
dt.plot_harmonised_magicc_projection(interim)

# %% [markdown]
# ## Comparison: harmonised MAGICC and one-box
#
# The harmonised MAGICC projections are the ones that are used.

# %%
dt.plot_one_box_vs_magicc(interim)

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
# ## Strength of latitudinal gradient
#
# The latitudinal gradient is a fixed pattern multiplied by a strength that changes over time:
#
# gradient(latitude, time) = pattern(latitude) $\times$ strength(time)
#
# - The pattern (the "EOF") is a fixed shape across the 12 latitude bands, in ppt.
#   It comes from the analysis behind the historical data and never changes.
#   Its area-weighted global mean is zero, so the gradient moves gas between latitudes
#   without changing the global mean.
# - The strength (the "principal component") is one number per time step.
#   It says how strongly, and in which direction, the pattern applies.
#   It starts from its value in the last historical year and changes with each scenario's emissions:
#
#   strength(year) = strength(last historical year)
#   + slope $\times$ (emissions(year) - emissions(last historical year))
#
#   with the slope from a regression on the historical data.
#   The annual values are then interpolated to monthly values that keep the annual means.
#
# The plots show the scenario emissions and the strength, not the gradient itself.

# %%
dt.plot_latitudinal_gradient(interim, emissions="scenario-emissions")

# %% [markdown]
# ## Gridded concentrations

# %%
# Scenario to show: vl, ln, l, ml, m, hl or h
scenario = "m"
dt.plot_gridded(interim, scenario=scenario)

# %%
