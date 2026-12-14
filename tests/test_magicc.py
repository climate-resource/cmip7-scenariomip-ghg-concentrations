"""
Tests of `cmip7_scenariomip_ghg_generation.magicc` that don't need to run MAGICC
"""

from __future__ import annotations

import dataclasses

import pytest

from cmip7_scenariomip_ghg_generation.config import REPO_ROOT, ConfigError, Download, LocalInput, Scenario, load_config
from cmip7_scenariomip_ghg_generation.magicc import check_matches

CONFIG = load_config(REPO_ROOT / "configs" / "cmip7-scenariomip-1.1.0.toml")

EMISSIONS = "data/emissions.csv"

SCENARIOS = """
[scenarios]
vl = { model = "Model A", scenario = "Low" }
h = { model = "Model B", scenario = "High" }
"""


def config_with(scenarios: dict[str, Scenario], emissions: LocalInput | Download = LocalInput(REPO_ROOT / EMISSIONS)):
    """Get the template configuration, with other scenarios and emissions input"""
    return dataclasses.replace(
        CONFIG,
        scenarios=scenarios,
        inputs=dataclasses.replace(CONFIG.inputs, scenario_emissions=emissions),
    )


def magicc_folder(tmp_path, text):
    """Make a folder like the output of `magicc.run`, with this config.toml"""
    folder = tmp_path / "magicc-output"
    folder.mkdir()
    (folder / "config.toml").write_text(text)

    return folder


@pytest.fixture
def folder(tmp_path):
    """MAGICC output, run on two scenarios with local emissions"""
    return magicc_folder(tmp_path, f'{SCENARIOS}\n[inputs.scenario_emissions]\npath = "{EMISSIONS}"\n')


def test_same(folder):
    check_matches(folder, config_with({"vl": Scenario("Model A", "Low"), "h": Scenario("Model B", "High")}))


def test_fewer_scenarios_and_other_names(folder):
    # MAGICC's results are found by model and scenario, the CMIP scenario name doesn't matter
    check_matches(folder, config_with({"l": Scenario("Model B", "High")}))


def test_same_file_spelled_differently(folder):
    check_matches(
        folder, config_with({"h": Scenario("Model B", "High")}, LocalInput(REPO_ROOT / "data/../" / EMISSIONS))
    )


def test_rest_of_saved_config_not_checked(tmp_path):
    # e.g. a config.toml from an older version of the code
    folder = magicc_folder(
        tmp_path, f'[old_section]\nkey = 1\n{SCENARIOS}\n[inputs.scenario_emissions]\npath = "{EMISSIONS}"\n'
    )

    check_matches(folder, config_with({"h": Scenario("Model B", "High")}))


def test_scenario_not_run(folder):
    config = config_with({"vl": Scenario("Model A", "Low"), "m": Scenario("Model C", "Medium")})

    with pytest.raises(ConfigError, match=r"(?m)not run on: m \(Model C, Medium\)$"):
        check_matches(folder, config)


def test_same_scenario_name_other_model(folder):
    with pytest.raises(ConfigError, match=r"not run on: vl \(Model B, Low\)"):
        check_matches(folder, config_with({"vl": Scenario("Model B", "Low")}))


@pytest.mark.parametrize(
    "emissions",
    (
        LocalInput(REPO_ROOT / "data/other-emissions.csv"),
        Download(f"https://example.org/{EMISSIONS}"),
    ),
    ids=["other-path", "url-instead-of-path"],
)
def test_other_emissions(folder, emissions):
    with pytest.raises(ConfigError, match="emissions input: this configuration uses"):
        check_matches(folder, config_with({"h": Scenario("Model B", "High")}, emissions))


def test_all_problems_reported(folder):
    config = config_with({"m": Scenario("Model C", "Medium")}, LocalInput(REPO_ROOT / "data/other-emissions.csv"))

    with pytest.raises(ConfigError, match="(?s)not run on: m .*emissions input"):
        check_matches(folder, config)


def test_no_saved_config(tmp_path):
    with pytest.raises(ConfigError, match="has no config.toml"):
        check_matches(tmp_path, CONFIG)


def test_no_folder(tmp_path):
    with pytest.raises(ConfigError, match="folder does not exist"):
        check_matches(tmp_path / "nothing-here", CONFIG)


@pytest.mark.parametrize(
    "text, message",
    (
        (f'[inputs.scenario_emissions]\npath = "{EMISSIONS}"\n', "at least one scenario"),
        (SCENARIOS, r"\[inputs.scenario_emissions\] is missing"),
        ("[scenarios", "not valid TOML"),
    ),
)
def test_broken_saved_config(tmp_path, text, message):
    with pytest.raises(ConfigError, match=message):
        check_matches(magicc_folder(tmp_path, text), CONFIG)


def test_real_magicc_output_matches_template():
    # The MAGICC output the template points to (only there if MAGICC was run on this machine)
    folder = CONFIG.inputs.magicc_output.path
    if not folder.exists():
        pytest.skip(f"{folder} does not exist")

    check_matches(folder, CONFIG)
