"""
Command-line interface
"""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Annotated

import pooch
import typer

from cmip7_scenariomip_ghg_generation.config import ConfigError
from cmip7_scenariomip_ghg_generation.generate import generate


def main(
    config: Annotated[Path, typer.Argument(help="Configuration file, see configs/", exists=True, dir_okay=False)],
) -> None:
    """
    Generate concentration files
    """
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s", datefmt="%H:%M:%S")
    # We log downloads ourselves
    pooch.get_logger().setLevel("WARNING")
    try:
        bundle = generate(config)
    except (ConfigError, FileExistsError, FileNotFoundError) as exc:
        typer.echo(f"Error: {exc}", err=True)
        raise typer.Exit(code=1) from exc

    typer.echo(f"Done: {bundle}")


if __name__ == "__main__":
    typer.run(main)
