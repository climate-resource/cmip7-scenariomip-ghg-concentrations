# CMIP7 ScenarioMIP GHG Concentrations

Generation of GHG concentration inputs (i.e. forcings) for CMIP7's ScenarioMIP.

This project is actively used to product CMIP7 future forcings.

This project is in the process of being reformatted.

### How to run, as per current refactoring

First, you need to install the environment (see below).

Then, there are a few files that are gitignored but are actually needed: the CSV emissions and the MAGICC folder.

To generate the forcings, run:

```
pixi run generate configs/<your-file>.toml
```

for example, to generate the CMIP7 ScenarioMIP concentrations, run:

```
pixi run generate configs/cmip7-scenariomip-1.1.0.toml
```



MAGICC now is run as a secondary step. If you need to generate gasses that use MAGICC output, run first:

```
pixi run run-magicc configs/<your-file>.toml
```
and then the generate step with the same config file.
Before doing anything, `generate` checks that the MAGICC results in `[inputs.magicc_output]` were made with
the same emissions input (same `path` or `url`) and on all of its `[scenarios]`, and stops with an error if not.

[TODO: make running magicc an automatic step if the magicc output folder is empty (and magicc is needed)]

### Publishing a release on Zenodo, as per current refactoring

Publishing is a set of separate steps, so that `generate` never needs a Zenodo token.
The settings are in the `[publishing]` table of the configuration.
The steps that talk to Zenodo need your Zenodo token in the environment variable `ZENODO_TOKEN`
(the original scripts also read it from a `.env` file; now, export it yourself, e.g. `set -a; source .env; set +a`).
To try things out, set `zenodo_domain = "sandbox"` (https://sandbox.zenodo.org, with its own token and record IDs).

1. Reserve the DOI of the new version: `pixi run reserve-doi configs/<your-file>.toml`.
   This creates the draft of the next version on Zenodo (or uses the existing draft). Nothing is published.
   Put the DOI in `[esgf] doi`: it is written in every file.
1. Generate the files (`pixi run generate`, see above).
1. Check the files: `pixi run check-release configs/<your-file>.toml`.
   It checks that all gases and scenarios have all their files, without gaps in time,
   and that all files carry the DOI and version of the configuration (and the DOI is not the placeholder).
   Add `--validate` to also validate them with input4MIPs-validation (slow).
1. Upload the ESGF-ready files to NERSC for the publication team (see [Uploading to NERSC](#uploading-to-nersc)).
1. Commit, then create the Zenodo-ready bundle: `pixi run bundle configs/<your-file>.toml`.
   It goes in `<[publishing] bundle_root>/<run id>`. The code is bundled from the current commit,
   so uncommitted changes are an error (`--allow-uncommitted` is only for trying things out).
   The bundle has the code, MAGICC and its output, the local inputs (downloaded inputs are listed instead),
   the intermediate data, the ESGF-ready files, `zenodo.json` (with the version and the references filled in)
   and the README for the Zenodo page.
1. Upload the bundle to the draft: `pixi run upload-to-zenodo configs/<your-file>.toml`.
   Check the draft on Zenodo, then update by hand what can't be set from `zenodo.json`
   (affiliations, as there can only be one per person in `zenodo.json`, and grants).
1. Publish: `pixi run upload-to-zenodo configs/<your-file>.toml --publish`
   (this uploads the bundle again, then publishes). This can't be undone.


## Status

- development: the project is actively being worked on

## Installation

We do all our environment management using [pixi](https://pixi.sh/latest).
To get started, you will need to make sure that pixi is installed
([instructions here](https://pixi.sh/latest),
we found that using the pixi provided script was best on a Mac).

To create the virtual environment, run

```sh
pixi install
pixi run pre-commit install
```

These steps are also captured in the `Makefile` so if you want a single
command, you can instead simply run `make virtual-enviroment`.

Having installed your virtual environment, you can now run commands in your
virtual environment using

```sh
pixi run <command>
```

For example, to run Python within the virtual environment, run

```sh
pixi run python
```

As another example, to run a notebook server, run

```sh
pixi run jupyter lab
```

## Creating the files for a new release

1. Receive data from the emissions team. They should send two files,
   which they produce with
   [this script](https://github.com/iiasa/emissions_harmonization_historical/blob/main/scripts/extract-for-ghg-concs.py):
    1. the emissions for each scenario,
       except for emissions of species
       that we derive from our inversions of sources like WMO (2022)
       (where we use only a single concentration projection,
       rather than having variation across scenarios)
    1. emissions for each scenario at the fossil/biosphere level.
       This is used for some extrapolations of latitudinal gradients.
       It's the same data as above, just at slightly higher sectoral detail.
1. Put the received emissions in `data/raw/input-scenarios`.
1. Copy the configuration of the last release in `configs/` and update it:
    - `[run] id`
    - `[inputs.scenario_emissions]` and `[inputs.fossil_emissions]`: the new files
    - `[scenarios]`: the markers, i.e. which model and scenario in the emissions data is each CMIP scenario
    - `[esgf] version`: pick whatever makes sense here (we don't have strong rules about our versioning yet)
    - `[magicc] output` and `[inputs.magicc_output]`: a new folder for the MAGICC results
1. Register the new source IDs in the controlled vocabularies (CVs).
   This requires updating [this file](https://github.com/PCMDI/input4MIPs_CVs/blob/main/CVs/input4MIPs_source_id.json)
   to include source IDs of the form "CR-scenario-esgf-version".
   In practice, simply copy the existing "CR-scenario-esgf-version"
   entries and update their version to match the ESGF version you used above.
   Then push this to GitHub, and set `[esgf] input4mips_cvs_source` to that commit,
   e.g. `"gh:c75a54d0af36dbedf654ad2eeba66e9c1fbce2a2"`.
   `generate` checks that the source IDs are registered before doing anything.
1. Reserve the DOI and put it in `[esgf] doi`
   (see [Publishing a release on Zenodo](#publishing-a-release-on-zenodo-as-per-current-refactoring)).
1. Run MAGICC, then generate (see [How to run](#how-to-run-as-per-current-refactoring)).
   To produce only some gases, list only those in `[run] gases`.
1. Check the emissions against the inverse emissions: `pixi run check-emissions configs/<your-file>.toml`.
1. Upload the results to NERSC for the publication team (see [Uploading to NERSC](#uploading-to-nersc)),
   then publish on Zenodo.

### Uploading to NERSC

- raw docs are pretty good: https://docs.nersc.gov/services/scp/
- command is something like `rsync --partial --progress -avR output-bundles/1.0.0/data/processed/esgf-ready/input4MIPs zrjn@dtn01.nersc.gov:/global/u2/z/zrjn/`
    - `-avR`: sets the flags for copying recursively and with the directory structure we want
    - `output-bundles/0.1.0/data/processed/esgf-ready/input4MIPs`: the directory you want to upload
    - `zrjn`: zeb's username, yours will be something like fb.
      You can get this by logging into jupyter then looking at the start of your shell.
    - `dtn01.nersc.gov:`: where we want to upload to
      get this from the docs https://docs.nersc.gov/services/scp/
    - `/global/u2/z/zrjn/`: the path we want to upload to. This is just my home directory
- move files to `/global/cfs/projectdirs/m4931/zrjn-tmp`, the 'staging' area effectively
- update permissions
    - make all directories readable by anyone: `find /global/cfs/projectdirs/m4931/zrjn-tmp/input4MIPs/ -type d -exec chmod 755 {} \;`
    - make all files readable by anyone: `find /global/cfs/projectdirs/m4931/zrjn-tmp/input4MIPs/ -type f -exec chmod 644 {} \;`
- message Sasha on slack with something like, "Hi, the files in `/path/to/suitable/level/dir` are ready to be published"

## Development

TODO: update this section as we add:

- tests
- anything else

Install and run instructions are the same as the above
(this is a simple repository,
without tests etc. so there are no development-only dependencies).

### Contributing

TODO: update as we figure out the structure

### Repository structure

TODO: update as we figure out the structure

We have a basic `Makefile` which captures key commands in one place
(for more thoughts on why this makes sense, see
[general principles: automation](https://gitlab.com/znicholls/mullet-rse/-/blob/main/book/general-principles/automation.md)).
For an introduction to `make`, see
[this introduction from Software Carpentry](https://swcarpentry.github.io/make-novice/).
Having said this, if you're not interested in `make`, you can just copy the
commands out of the `Makefile` by hand and you will be 90% as happy.

### Tools

In this repository, we use the following tools:

- git for version-control (for more on version control, see
  [general principles: version control](https://gitlab.com/znicholls/mullet-rse/-/blob/main/book/theory/version-control.md))
    - for these purposes, git is a great version-control system so we don't
      complicate things any further. For an introduction to Git, see
      [this introduction from Software Carpentry](http://swcarpentry.github.io/git-novice/).
- [Pixi](https://pixi.sh/latest/) for environment management
  (for more on environment management, see
  [general principles: environment management](https://gitlab.com/znicholls/mullet-rse/-/blob/main/book/theory/environment-management.md))
    - there are lots of environment management systems.
      Pixi works well in our experience and,
      for projects that need conda,
      it is the only solution we have tried that worked really well.
    - we track the `pixi.lock` file so that the environment
      is completely reproducible on other machines or by other people
      (e.g. if you want a colleague to take a look at what you've done)
- [pre-commit](https://pre-commit.com/) with some very basic settings to get some
  easy wins in terms of maintenance, specifically:
    - code formatting with [ruff](https://docs.astral.sh/ruff/formatter/)
    - basic file checks (removing unneeded whitespace, not committing large
      files etc.)
    - (for more thoughts on the usefulness of pre-commit, see
      [general principles: automation](https://gitlab.com/znicholls/mullet-rse/-/blob/main/book/general-principles/automation.md)
    - track your notebooks using
    [jupytext](https://jupytext.readthedocs.io/en/latest/index.html)
    (for more thoughts on the usefulness of Jupytext, see
    [tips and tricks: Jupytext](https://gitlab.com/znicholls/mullet-rse/-/blob/main/book/tips-and-tricks/managing-notebooks-jupytext.md))
        - this avoids nasty merge conflicts and incomprehensible diffs

### General background

- relationship between this repo and https://github.com/PCMDI/input4MIPs_CVs
    - this repo pulls information from the 'source ID' fine in input4MIPs_CVs,
      this file: https://github.com/PCMDI/input4MIPs_CVs/blob/main/CVs/input4MIPs_source_id.json
    - in there, it is looking for keys like 'CR-*', to make sure that the 'source ID' (think unique ID) we use is 'registered'/known to in input4MIPs_CVs
    - the trick we play is that we can point to a specific commit or branch of input4MIPs_CVs, and then this repo is still happy.
    - the idea of input4MIPs_CVs is make sure that the wider forcings team is aware of what is coming and can manage some of the metadata around all of these different contributions (that come from different people)
    - we write the files using this information, so we can't really get it wrong but doing it this way means this metadata is defined in one spot, so it's a bit easier to manage

## Original template

This project was generated from this template:
[basic python repository](https://gitlab.com/openscm/copier-basic-python-repository).
[copier](https://copier.readthedocs.io/en/stable/) is used to manage and
distribute this template.
