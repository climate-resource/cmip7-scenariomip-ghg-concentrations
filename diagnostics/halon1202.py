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
# # Diagnostics for halon1202
#
# We don't publish concentrations of this gas, it is only needed for MAGICC.
# So there is no seasonality, latitudinal gradient or gridded data, and the history is from WMO (2022) too.

# %%
import diagnostic_tools as dt

# %%
RUN_ID = "cmip7-scenariomip-1.1.0"

# %%
interim = dt.load_interim(RUN_ID, gas="halon1202")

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
# - in the original workflow, also as a check of the emission scenarios that MAGICC runs:
#   the emissions team's scenarios must agree with these inverse emissions (up to 2100).
#   MAGICC itself runs on the emissions team's scenarios, not on these emissions.
#   This check hasn't been ported yet.

# %%
dt.plot_inverse_emissions(interim)

# %%
