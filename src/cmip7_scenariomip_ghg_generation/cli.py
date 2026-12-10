"""
Command-line interface

Each command has a pixi task, e.g. `pixi run generate configs/cmip7-scenariomip-1.1.0.toml`.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Generator
from contextlib import contextmanager
from pathlib import Path
from typing import Annotated

import pooch
import typer

from cmip7_scenariomip_ghg_generation import check_emissions, magicc
from cmip7_scenariomip_ghg_generation.config import ConfigError
from cmip7_scenariomip_ghg_generation.generate import generate

app = typer.Typer(add_completion=False, no_args_is_help=True)

ConfigFile = Annotated[Path, typer.Argument(help="Configuration file, see configs/", exists=True, dir_okay=False)]


@contextmanager
def _errors_as_messages() -> Generator[None, None, None]:
    """Set up logging, and show expected errors as a message rather than a traceback"""
    # Only our own messages, other packages (e.g. those running MAGICC) are very chatty
    logging.basicConfig(level=logging.WARNING, format="%(asctime)s %(message)s", datefmt="%H:%M:%S")
    logging.getLogger("cmip7_scenariomip_ghg_generation").setLevel(logging.INFO)
    # We log downloads ourselves
    pooch.get_logger().setLevel("WARNING")
    try:
        yield
    except (ConfigError, FileExistsError, FileNotFoundError) as exc:
        typer.echo(f"Error: {exc}", err=True)
        raise typer.Exit(code=1) from exc


def _run(step: Callable[[Path], Path], config: Path) -> None:
    """Run a step that creates a folder"""
    with _errors_as_messages():
        out = step(config)

    typer.echo(f"Done: {out}")


@app.command(name="generate")
def generate_command(config: ConfigFile) -> None:
    """
    Generate concentration files
    """
    _run(generate, config)


@app.command(name="run-magicc")
def run_magicc_command(config: ConfigFile) -> None:
    """
    Run MAGICC on the emission scenarios, and save the results
    """
    _run(magicc.run, config)


@app.command(name="check-emissions")
def check_emissions_command(config: ConfigFile) -> None:
    """
    Check the emission scenarios against the inverse emissions of the WMO (2022) and Western et al. (2024) gases

    Needs a run of `generate` with the same configuration.
    """
    with _errors_as_messages():
        result = check_emissions.check(config)

    typer.echo(
        f"Emission scenarios vs. inverse emissions, up to {check_emissions.LAST_YEAR} "
        f"(tolerance: atol {check_emissions.ATOL} in the units shown, rtol {check_emissions.RTOL})"
    )
    by_gas = result.groupby(["gas", "unit"], sort=False).agg(
        max_abs_diff=("max_abs_diff", "max"),
        max_rel_diff=("max_rel_diff", "max"),
        scenarios_ok=("ok", lambda ok: f"{ok.sum()}/{ok.size}"),
    )
    typer.echo(by_gas.reset_index().to_string(index=False, float_format="{:.3g}".format))
    if not result["ok"].all():
        typer.echo("Not ok:", err=True)
        typer.echo(result[~result["ok"]].to_string(index=False, float_format="{:.3g}".format), err=True)
        raise typer.Exit(code=1)

    typer.echo(f"All ok ({result['gas'].nunique()} gases, {result['scenario'].nunique()} scenarios)")


if __name__ == "__main__":
    app()
