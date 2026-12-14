# Notes from the old workflow

The old workflow (Prefect flows in `src/cmip7_scenariomip_ghg_generation/main_flow.py` and the notebooks in `notebooks/`)
had comments and explanations that are not in the new pipeline.
They are collected here, so they are not lost when the old workflow is deleted.

References are `file:line` at tag `v1.1.0`, the release that produced the published data.
To read an old file after it has been deleted, run `git show v1.1.0:notebooks/<file>`.

Comments that have already been carried over to the new code or to `README_exceptions.md` are not repeated here
(for example the one-box model explanation, the Western et al. (2024) extension, the CDIAC unit check,
the wall control points, the mid-year assumption, the unphysical-value adjustments and the c8f18 gradient).

## Data and method notes

### halon1202 is not in the CMIP7 historical global means

`notebooks/0010_create-single-concentration-projection-annual-mean-file.py:74`
and `notebooks/1000_interpolate-annual-mean-to-monthly.py:111`:
"No idea why Malte didn't include halon1202 in historical, but there it is".
halon1202 is therefore also skipped in the monthly overlap check (`1000_...:319`) and is "just ignored"
in the concentration-driven MAGICC run (`notebooks/1200_run-magicc-concentration-driven.py:247`).

### Scaling-based infilling of emissions (now done by the emissions team)

`notebooks/0020_create-complete-emission-scenario.py:153-180`.
Originally, this repo infilled some emissions itself. This moved to the emissions team;
the old notebook only checked that the transfer happened correctly.
The method is "pre-industrial aware scaling" of a follower gas `f` on a leader gas `l`:

    f_future = (l_future - l_0) * (f_harmonisation_year - f_0) / (l_harmonisation_year - l_0) + f_0

so that the follower goes back to its pre-industrial value when the leader does,
the follower stays harmonised, and the transition between these two points is linear.
The pairs (follower: leader) were:

| Follower | Leader |
| --- | --- |
| C3F8, C4F10, C5F12, C7F16, C8F18, CHCl3 | C2F6 |
| cC4F8, SO2F2 | CF4 |
| HFC236fa | HFC245fa |
| HFC152a | HFC4310mee |
| HFC365mfc, CH2Cl2 | HFC134a |
| NF3 | SF6 |

The new pipeline does not run this check (see "Checks that are not in the new pipeline" below).

### Inverse emissions differ from the extensions

`notebooks/0020_create-complete-emission-scenario.py:375`:
the emissions inverted from the concentrations differ from the emissions of the extensions (after 2100).
"They're not the same, which makes sense because we didn't tell the extensions team
to use the inverse of WMO 2022 and Western to create their extensions."
Keep this in mind when reading the `check-emissions` output after 2100.

### Overlap with the historical monthly data

`notebooks/1000_interpolate-annual-mean-to-monthly.py:324`:
the projected monthly values match the CMIP7 historical monthly values (without seasonality)
except in the last 6 months of the historical period,
"where there can be differences because we now have data for 2023 rather than using an extrapolation"
(the mean-preserving interpolation of the historical data used an extrapolation at its end).

**The check never ran.** It selects the values with `.isel(time=slice(-6, 0, None))`,
which is empty (it means "from 6 before the end up to position 0"), so it compares two empty arrays and always passes.
"All except the last 6 months" would be `slice(None, -6)`. So the statement above was never tested.

### Rounding

`notebooks/1100_create-esgf-files.py:167`: "Need some rounding here or in
`1010_scale-seasonality-based-on-annual-mean`" (and the same for `1030_scale-latitudinal-gradient-based-on-emissions`).
The rounding was never added. It is linked to the iterations needed to remove unphysical values
("Iterate to avoid stupid rounding errors").

### ch2cl2 and its short lifetime

`notebooks/2001_compare-local-to-esgf.py:178` and `:271`: ch2cl2 has a very short lifetime (176 days),
"so the differing extensions (actual extension vs. implicit extension in MAGICC) matter more".
Expect larger differences for ch2cl2 in any comparison between versions or with MAGICC.

### Differences between v1.0.0 and v1.1.0 on ESGF

`notebooks/2001_compare-local-to-esgf.py:100-280` compared the local output with ESGF and
used different tolerances per scenario and gas:

- all scenarios except vl: `atol=1e-3, rtol=1e-3` after rounding to 3 decimals; ch2cl2 `rtol=1e-2`.
  "The extensions mean the data is slightly different, particularly because of the mean-preserving interpolation."
- vl: "there was a very small difference in input emissions for v1.0.0 and spurious negative values (my fault)".
  hfc152a (`atol=2.5`) and hfc245fa (`atol=0.07`) have "relatively big differences due to fixing lat. gradient";
  ch2cl2 `atol=2e-3`; all other gases `atol=1e-8, rtol=1e-3`.

## MAGICC notes

- `notebooks/0021_run-magicc.py:237`: the MAGICC end year is set in gcages,
  "which I don't love but is fine for now" (still true in `magicc.py`).
- `notebooks/1200_run-magicc-concentration-driven.py:18`: this notebook ran MAGICC driven by the concentrations
  we publish, to show the temperature response to them. They are not identical to MAGICC's own concentrations,
  because of the different history, the harmonisation and the direct use of e.g. the WMO (2022) scenarios.
  It was not called by the Prefect flow. Its open points:
  - `:369` "TODO: consider updating solar and volcanic here too"
  - `:693` the temperatures are "not adjusted to assessed warming hence can differ from 'normal' reporting".

## Open TODOs and ideas

- `notebooks/1100_create-esgf-files.py:605` (still in `esgf_files.py`): calculate the nominal resolution rather than guessing it.
- `notebooks/1100_create-esgf-files.py:646`: "Yuck implicit coupling" between the variable name and the file writing.
- `notebooks/1100_create-esgf-files.py:709`: validation of the written files with `input4mips_validation`
  (`validate_tree`) was turned off: "very slow hence waste of time. Probably move into another step at some point
  (and just validate the entire written tree at once)."
- `notebooks/1101_create-esgf-files-equivalent-species.py:311`: "TODO: be more careful with references"
  (the equivalent species only carry the references of their reference gas, see `README_exceptions.md`).
- `notebooks/2000_plot-marker-overview.py:479`, other notebooks to write:
  - a comparison of the MAGICC emissions-driven and concentration-driven projections for the markers,
    "i.e. make sure that the difference isn't too large"
  - a comparison of the CMIP6 and CMIP7 ScenarioMIP global-mean annual-mean concentrations
    (history and projections), splitting the change into the scenario change and the MAGICC update.
- `notebooks/2000_plot-marker-overview.py:308` and `:329`: fix the legend position,
  and calculate the extra variables in an upstream step.

## Publishing

The publishing steps are now `src/cmip7_scenariomip_ghg_generation/publishing.py`
(`pixi run reserve-doi`, `check-release`, `bundle`, `upload-to-zenodo`, see README.md). What changed:

- `prefect_tasks/zenodo.py:get_doi` used the placeholder DOI `no-zenodo-token` when there was no token
  and carried on. Now `reserve-doi` is a separate step, and `check-release` refuses the placeholder.
- The number of files was checked against a fixed 8050
  (`scripts/create-latest-set-of-concentration-files.sh`: "46 species, 7 scenarios,
  5 different resolution-frequency combinations, 5 different time slices").
  `check-release` works out what is expected from the configuration instead, and finds 8050 files for v1.1.0
  (halon1202 is only used for the equivalent species, so it has no files).
- `main_flow.py:885` copied `Makefile`, `README.md`, `data/raw`, `magicc`, `notebooks`, `pixi.lock`,
  `pyproject.toml`, `scripts`, `src` and `zenodo.json` from the working copy into the output folder.
  The bundle now has a `git archive` of the current commit instead (uncommitted changes are an error),
  plus the local inputs and MAGICC.
  Like before, inputs that are downloaded are not bundled (before: those "Backed by DOI").
- The references were saved in a database during the run (`data/interim/references.db`)
  and read when bundling. They now come from the code (`generate.get_references`).
- The bundle left out `.complete` and `chk` files, which the new pipeline doesn't make,
  and the executed notebooks were not bundled either.
- The README on the Zenodo page told users to start a Prefect server and run
  `scripts/create-latest-set-of-concentration-files.sh`, and to compare with ESGF using
  `notebooks/2001_compare-local-to-esgf.py`. It now uses `pixi run generate` and `pixi run test-against-baseline`.
- Tip from `scripts/create-zenodo-ready-bundle.py:436` and `scripts/upload-to-zenodo.py:78`,
  "Helpful if you need to work out how identifiers look in Zenodo JSON":
  `ZenodoInteractor(token=...).get_metadata("14892947")["metadata"]["related_identifiers"]`.
- After uploading, still by hand: "update affiliations (can't have multiple from zenodo.json)" and
  "update grants (can't upload from zenodo.json)" (`scripts/upload-to-zenodo.py:93`).
- The ESGF upload (via NERSC) stays manual, see README.md.

## Checks that are not in the new pipeline

These checks did not change the data, but the new pipeline does not run them:

1. **Scaling-based infilling** (`0020_...:182-308`): that the infilled gases follow their leader (table above),
   with `atol=0.01`.
2. **Monthly overlap with history** (`1000_...:319-330`): that the monthly projections without seasonality
   match the CMIP7 historical monthly values, except in the last 6 months.
   In practice this check was empty and never compared anything (see above).
   The new pipeline only checks the annual mean in the overlap year and that all scenarios agree in December
   of the last historical year (`monthly.py`).
3. **Comparison with ESGF** (`2001_compare-local-to-esgf.py`, with `esgf-url-checksums.json`):
   downloads the published files and compares them with the local ones.
   The new pipeline compares with a local baseline instead (`pixi run test-against-baseline`).
4. **File validation** with `input4mips_validation` (already turned off in the old workflow, see above).
