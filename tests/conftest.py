"""
Shared test configuration

Adds the command-line options used by `test_against_baseline.py`.
"""

from __future__ import annotations

import argparse
from typing import Any

import pytest

DEFAULT_BASELINE = "baseline-cmip7-1.1.0"
"""Baseline used when `--baseline` is not given"""


class _OnlyOnce(argparse.Action):
    """Store an option's value, but fail if the option is given more than once"""

    def __call__(
        self, parser: argparse.ArgumentParser, namespace: argparse.Namespace, values: Any, option_string: Any = None
    ) -> None:
        if getattr(namespace, self.dest, None) is not None:
            parser.error(f"{option_string} can only be given once (check one run at a time)")

        setattr(namespace, self.dest, values)


def pytest_addoption(parser: pytest.Parser) -> None:
    """
    Add command-line options

    Parameters
    ----------
    parser
        Parser to add the options to
    """
    group = parser.getgroup("baseline", "Comparison of runs against a baseline run")
    group.addoption(
        "--run",
        action=_OnlyOnce,
        default=None,
        metavar="RUN",
        help="Run to check against the baseline: a run ID in output-bundles/ or a path.",
    )
    group.addoption(
        "--baseline",
        default=DEFAULT_BASELINE,
        metavar="RUN",
        help=f"Baseline to compare against: a run ID in output-bundles/ or a path (default: {DEFAULT_BASELINE}).",
    )
    group.addoption(
        "--gas",
        action="append",
        default=[],
        metavar="GAS",
        help="Only check this gas (repeat for several). "
        "By default every gas is checked and gases a run does not contain are skipped. "
        "Gases given here must be in the run.",
    )
