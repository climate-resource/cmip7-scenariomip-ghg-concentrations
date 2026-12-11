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
# # Diagnostics for hfc134aeq
#
# hfc134aeq is an equivalent species. It groups the fluorinated gases without chlorine or bromine
# (hfcs, pfcs, sf6, nf3 and so2f2), and expresses them as one concentration of hfc134a:
# the one that has the same radiative effect
# as all the gases together (see README_exceptions.md).

# %%
import diagnostic_tools as dt

# %%
RUN_ID = "cmip7-scenariomip-1.1.0"

# %%
interim = dt.load_interim(RUN_ID, gas="hfc134aeq")

# %% [markdown]
# ## Components
#
# Each component is weighted with its radiative efficiency, i.e. how strongly it warms per concentration:
#
# $$C_{hfc134aeq} = \frac{\sum_i C_i \times E_i}{E_{hfc134a}}$$
#
# where $C_i$ is the concentration of each component and $E_i$ its radiative efficiency.
# The input data is the run's own files of the components (monthly values on the 15-degree grid),
# so seasonality and latitudinal gradient come from the components.

# %%
dt.print_components(interim)

# %% [markdown]
# ## Contributions of the components

# %%
# Scenario to show: vl, ln, l, ml, m, hl or h
scenario = "m"
dt.plot_contributions(interim, scenario=scenario)

# %% [markdown]
# ## Gridded concentrations

# %%
# Scenario to show: vl, ln, l, ml, m, hl or h
scenario = "m"
dt.plot_gridded(interim, scenario=scenario)
