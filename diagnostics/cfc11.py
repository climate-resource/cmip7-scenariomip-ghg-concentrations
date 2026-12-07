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
# # Diagnostics for cfc11

# %%
import diagnostic_tools as dt

# %%
RUN_ID = "cmip7-scenariomip-1.1.0"

# %%
interim = dt.load_interim(RUN_ID, gas="cfc11")

# %%
dt.print_input_data(interim)

# %% [markdown]
# ## Comparing datasets: annual means

# %%
dt.plot_annual_mean(interim)

# %% [markdown]
# ## Intermediate product: merging historical and future projections
#
# All scenarios follow the same projections

# %%
dt.plot_monthly_mean(interim)

# %% [markdown]
# ## Seasonality
#
# All scenarios follow the same projections

# %%
dt.plot_seasonality(interim)

# %% [markdown]
# ## Inverse emissions
#
# The emissions that would produce the concentrations above.
# They come from inverting a one-box model,
# in which the gas is emitted into one well-mixed box and decays with its lifetime:
#
# $$\frac{dC}{dt} = E - \frac{C}{\tau} \quad\Rightarrow\quad E = \frac{dC}{dt} + \frac{C}{\tau}$$
#
# where $C$ is the concentration, $E$ the emissions (in concentration units per year)
# and $\tau$ the lifetime.
#
# They are not published. They are used
#
# - for this gas' latitudinal gradient,
#   which is scaled with the change in emissions after the last historical year
# - as input to MAGICC: the inverse emissions of all 16 gases with a single projection
#   go into the emission scenarios that MAGICC runs.
#   MAGICC's output is then used for the projections of these 28 gases:
#
# co2, ch4, n2o, c2f6, c3f8, c4f10, c5f12, c6f14, c7f16, c8f18, cc4f8, cf4, ch2cl2, chcl3,
# hfc125, hfc134a, hfc143a, hfc152a, hfc227ea, hfc23, hfc236fa, hfc245fa, hfc32, hfc365mfc, hfc4310mee,
# nf3, sf6, so2f2

# %%
dt.plot_inverse_emissions(interim)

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
#   It starts from its value in the last historical year and changes with the emissions:
#
#   strength(year) = strength(last historical year)
#   + slope $\times$ (emissions(year) - emissions(last historical year))
#
#   with the slope from a regression on the historical data.
#   The annual values are then interpolated to monthly values that keep the annual means.
#
# The plots show the emissions and the strength, not the gradient itself.

# %%
dt.plot_latitudinal_gradient(interim)

# %% [markdown]
# ## Gridded concentrations

# %%
dt.plot_gridded(interim)

# %%

# %%
