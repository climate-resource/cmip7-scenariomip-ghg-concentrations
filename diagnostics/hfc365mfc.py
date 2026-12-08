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
# The published files for hfc365mfc come from MAGICC (harmonised to the historical concentrations),
# which isn't ported yet.
# The gas is also projected with the one-box model, only to compare the two methods
# (see README_exceptions.md).
# For now, this notebook shows the one-box projection only.

# %%
import diagnostic_tools as dt

# %%
RUN_ID = "cmip7-scenariomip-1.1.0"

# %%
interim = dt.load_interim(RUN_ID, gas="hfc365mfc")

# %%
dt.print_input_data(interim)

# %% [markdown]
# ## One-box projections
#
# Each scenario's concentrations are projected from its emissions with a one-box model,
# in which the gas is emitted into one well-mixed box and decays with its lifetime:
#
# $$\frac{dC}{dt} = \alpha E - \frac{C}{\tau}$$
#
# where $C$ is the concentration, $E$ the emissions (in mass units per year),
# $\alpha$ the factor that converts mass into concentration and $\tau$ the lifetime.
# Each scenario starts from the historical concentration in the last historical year.
# The model doesn't use MAGICC.

# %%
dt.plot_one_box_projection(interim)
