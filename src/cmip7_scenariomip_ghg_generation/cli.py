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

from cmip7_scenariomip_ghg_generation import check_emissions, magicc, publishing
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
    except (ConfigError, FileExistsError, FileNotFoundError, publishing.PublishingError) as exc:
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


@app.command(name="reserve-doi")
def reserve_doi_command(config: ConfigFile) -> None:
    """
    Reserve the DOI of the next Zenodo version, to put in [esgf] doi before generating

    Creates the draft of the next version on Zenodo ([publishing]) if there is none. Nothing is published.
    Needs your Zenodo token in the environment variable ZENODO_TOKEN.
    """
    with _errors_as_messages():
        doi = publishing.reserve_doi(config)

    typer.echo(f"Reserved DOI: {doi}")
    typer.echo(f'Put it in {config}: [esgf] doi = "{doi}", then run `pixi run generate`')


@app.command(name="check-release")
def check_release_command(
    config: ConfigFile,
    validate: Annotated[bool, typer.Option(help="Also validate the files with input4MIPs-validation (slow)")] = False,
) -> None:
    """
    Check that the generated files are complete and carry the right DOI and version

    Needs a run of `generate` with the same configuration.
    """
    with _errors_as_messages():
        result = publishing.check_release(config, validate=validate)

    typer.echo(f"{result.n_files} files")
    for note in result.notes:
        typer.echo(f"Note: {note}")

    if result.problems:
        typer.echo("Not ready to release:", err=True)
        for problem in result.problems:
            typer.echo(f"- {problem}", err=True)

        raise typer.Exit(code=1)

    typer.echo("Ready to release")


@app.command(name="bundle")
def bundle_command(
    config: ConfigFile,
    allow_uncommitted: Annotated[
        bool,
        typer.Option(help="Bundle even if there are uncommitted changes (not in the bundle). Never for a release."),
    ] = False,
) -> None:
    """
    Create the Zenodo-ready bundle of a run, in [publishing] bundle_root

    Needs a run of `generate` with the same configuration.
    """
    with _errors_as_messages():
        out = publishing.create_bundle(config, allow_uncommitted=allow_uncommitted)

    typer.echo(f"Done: {out}")


@app.command(name="upload-to-zenodo")
def upload_to_zenodo_command(
    config: ConfigFile,
    publish: Annotated[bool, typer.Option(help="Publish the draft after uploading. This can't be undone.")] = False,
) -> None:
    """
    Upload the Zenodo-ready bundle of a run to its draft on Zenodo ([publishing])

    Needs `bundle` first, and your Zenodo token in the environment variable ZENODO_TOKEN.
    The draft is only published with --publish.
    """
    with _errors_as_messages():
        url = publishing.upload(config, publish=publish)

    typer.echo(f"Published the new record at {url}" if publish else f"You can preview the draft upload at {url}")
    typer.echo("Next steps:")
    for step in publishing.NEXT_STEPS_AFTER_UPLOAD:
        typer.echo(f"- {step}")


if __name__ == "__main__":
    app()
