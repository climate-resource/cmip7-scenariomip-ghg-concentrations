"""
Gases that are based on WMO (2022)
"""

from __future__ import annotations

from pathlib import Path

import pandas as pd

from cmip7_scenariomip_ghg_generation.references import (
    MEINSHAUSEN_ET_AL_SCENARIOS,
    NICHOLLS_ET_AL_HISTORICAL,
    NICHOLLS_ET_AL_SCENARIOS,
    WMO_2022,
)
from cmip7_scenariomip_ghg_generation.single_projection import to_table

GASES = (
    "ccl4",
    "cfc11",
    "cfc12",
    "cfc113",
    "cfc114",
    "cfc115",
    "ch3br",
    "ch3ccl3",
    "ch3cl",
    "halon1202",
    "halon1211",
    "halon1301",
    "halon2402",
)
"""Gases that use WMO (2022) and have been ported"""

GASES_WITHOUT_HISTORY = ("halon1202",)
"""
Gases without historical data in CMIP7

Without history there is no seasonality or latitudinal gradient, so we don't publish these.
We only need them because MAGICC needs their emissions.
"""

GASES_WITH_NEGATIVE_EMISSIONS = ("halon1202",)
"""
Gases for which all negative inverse emissions are set to zero

Their data is rounded so coarsely that it sometimes drops faster than the gas can decay.
"""

INPUT = "wmo_2022"
"""Name of the input in the configuration"""

INPUT_DESCRIPTION = "WMO (2022) projections"
"""What the input data is"""

REFERENCES = (NICHOLLS_ET_AL_HISTORICAL, NICHOLLS_ET_AL_SCENARIOS, MEINSHAUSEN_ET_AL_SCENARIOS, WMO_2022)
"""References that apply to these gases (both for the scenarios and their extensions)"""


def read(raw_file: Path) -> pd.DataFrame:
    """
    Read the WMO (2022) spreadsheet

    Parameters
    ----------
    raw_file
        Path to the spreadsheet

    Returns
    -------
    :
        Mixing ratios on 1 January, with years as columns and (unit, ghg) as index
    """
    return to_table(pd.read_excel(raw_file))
