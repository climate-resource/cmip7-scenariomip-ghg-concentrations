"""
Unit registry used everywhere
"""

from __future__ import annotations

import openscm_units
import pint_xarray

ur = pint_xarray.setup_registry(openscm_units.unit_registry)
"""Unit registry, set up for use with xarray"""

Q = ur.Quantity
"""Quantity, i.e. a value with units"""


def get_only(values: object, what: str) -> str:
    """
    Get the only unique value

    Parameters
    ----------
    values
        Values, e.g. the units in an index

    what
        What the values are (for the error message)

    Returns
    -------
    :
        The only unique value

    Raises
    ------
    ValueError
        There isn't exactly one unique value
    """
    unique = sorted(set(values))
    if len(unique) != 1:
        msg = f"Expected one {what}, found {unique}"
        raise ValueError(msg)

    return unique[0]
