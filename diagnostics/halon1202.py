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

# %% [markdown]
# ## Annual mean

# %%
dt.plot_annual_mean(interim)

# %% [markdown]
# ## Monthly mean

# %%
dt.plot_monthly_mean(interim)

# %% [markdown]
# ## Inverse emissions

# %%
dt.plot_inverse_emissions(interim)
