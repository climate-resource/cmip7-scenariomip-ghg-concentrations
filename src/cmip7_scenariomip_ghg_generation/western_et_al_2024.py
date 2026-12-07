"""
Gases that are based on Western et al. (2024)
"""

from __future__ import annotations

import zipfile
from pathlib import Path

import numpy as np
import pandas as pd

from cmip7_scenariomip_ghg_generation.constants import GHG_LIFETIMES
from cmip7_scenariomip_ghg_generation.references import (
    MEINSHAUSEN_ET_AL_SCENARIOS,
    NICHOLLS_ET_AL_HISTORICAL,
    NICHOLLS_ET_AL_SCENARIOS,
    WESTERN_ET_AL_2024,
)
from cmip7_scenariomip_ghg_generation.single_projection import to_table
from cmip7_scenariomip_ghg_generation.units import Q

GASES = ("hcfc22", "hcfc141b", "hcfc142b")
"""Gases that use Western et al. (2024) and have been ported"""

INPUT = "western_et_al_2024"
"""Name of the input in the configuration"""

INPUT_DESCRIPTION = "Western et al. (2024) projections"
"""What the input data is"""

REFERENCES = (NICHOLLS_ET_AL_HISTORICAL, NICHOLLS_ET_AL_SCENARIOS, MEINSHAUSEN_ET_AL_SCENARIOS, WESTERN_ET_AL_2024)
"""References that apply to these gases (both for the scenarios and their extensions)"""


def read(zip_file: Path) -> pd.DataFrame:
    """
    Read the projections from the zip file published with Western et al. (2024)

    Parameters
    ----------
    zip_file
        Path to the zip file

    Returns
    -------
    :
        Mixing ratios on 1 January, with years as columns and (unit, ghg) as index
    """
    with zipfile.ZipFile(zip_file) as archive, archive.open("Projections/hcfc_projections_v2.csv") as fh:
        # The first line is a comment
        return to_table(pd.read_csv(fh, skiprows=1))


def extend(source: pd.DataFrame, gas: str) -> pd.DataFrame:
    r"""
    Extend a gas' projection from 2100 to 2500

    We assume that the gas' atmospheric concentration can be modelled by a simple one-box model

    $$
    \frac{dC}{dt} = \alpha E - \frac{C}{\tau}
    $$

    We solve for emissions in the last year, using the gradient and concentration in the last year.
    Then we assume that emissions stay constant and run the model forward with annual steps.
    (The original notebook called this conservative. Compared with WMO (2022), the result is higher
    for hcfc141b but lower for hcfc22 and hcfc142b, because their 2100 values are already lower.)

    Parameters
    ----------
    source
        Mixing ratios on 1 January, with years as columns and (unit, ghg) as index

    gas
        Gas to extend

    Returns
    -------
    :
        Mixing ratios of the gas, extended to 2500
    """
    extended = source.loc[source.index.get_level_values("ghg") == gas].copy()
    np.testing.assert_equal(extended.columns, np.arange(extended.columns.min(), extended.columns.max() + 1))

    (unit,) = extended.index.get_level_values("unit")
    lifetime = GHG_LIFETIMES[gas]
    timestep = Q(1, "yr")
    last_year = extended.columns.max()
    values = extended.loc[(unit, gas)]
    emissions = (Q(values[last_year], unit) - Q(values[last_year - 1], unit)) / timestep + Q(
        values[last_year], unit
    ) / lifetime

    new_years = np.arange(last_year + 1, 2500 + 1)
    extended.loc[:, new_years] = np.nan
    for year in new_years:
        dc_dt = emissions - Q(extended.loc[(unit, gas), year - 1], unit) / lifetime
        extended[year] = extended[year - 1] + (timestep * dc_dt).to(unit).m

    # Adding the years one at a time leaves the data scattered in memory
    return extended.copy()
