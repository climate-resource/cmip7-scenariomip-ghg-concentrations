"""
Linear regression
"""

from __future__ import annotations

import numpy as np
import pandas as pd


def fit_line(data: pd.DataFrame) -> tuple[float, float]:
    """
    Fit a line through data

    Parameters
    ----------
    data
        Data, with x as the first column and y as the second

    Returns
    -------
    :
        Slope and intercept
    """
    x, y = (data.iloc[:, i].to_numpy() for i in (0, 1))
    slope, intercept = np.linalg.lstsq(np.vstack([x, np.ones(x.size)]).T, y, rcond=None)[0]

    return slope, intercept
