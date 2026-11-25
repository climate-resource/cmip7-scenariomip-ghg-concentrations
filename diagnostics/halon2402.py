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
# # Diagnostics for halon2402

# %%
import diagnostic_tools as dt

# %%
RUN_ID = "cmip7-scenariomip-1.1.0"

# %%
interim = dt.load_interim(RUN_ID, gas="halon2402")

# %% [markdown]
# ## Annual mean

# %%
dt.plot_annual_mean(interim)

# %% [markdown]
# ## Monthly mean

# %%
dt.plot_monthly_mean(interim)

# %% [markdown]
# ## Seasonality

# %%
dt.plot_seasonality(interim)

# %% [markdown]
# ## Inverse emissions

# %%
dt.plot_inverse_emissions(interim)

# %% [markdown]
# ## Latitudinal gradient

# %%
dt.plot_latitudinal_gradient(interim)

# %% [markdown]
# ## Gridded concentrations

# %%
dt.plot_gridded(interim)
