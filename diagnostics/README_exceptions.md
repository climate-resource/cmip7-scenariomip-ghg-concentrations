# Exceptions: one-box gases

Gases that are projected with the one-box model but need special handling.
All of these come from the original workflow; the port keeps them so that the results stay identical.
They are listed here to discuss with colleagues whether they are still the right choices.

## c4f10, c5f12, c6f14, c7f16, cc4f8: no seasonality

The historical data has no seasonal cycle for these gases
(there is no `<gas>_observational-network_seasonality.nc` in the Zenodo archive,
and their historical seasonality is exactly zero).
So their projections have no seasonality either.

Status: ported, identical to the original workflow.

## hfc125: extra negative-value adjustment

When the global mean, seasonality and latitudinal gradient are added up,
some latitudes can end up with negative concentrations.
For all gases, the latitudinal gradient is first scaled down where it alone would cause negative values.
For hfc125, a second adjustment then scales the gradient down further
in years where the sum of all three is still negative.
It is needed in all 7 scenarios.

The original code allows this second adjustment only for
hfc125, hfc134a, hfc152a, hfc245fa, hfc32, hfc4310mee and so2f2,
with the comment "I haven't thought this through for other gases".
For any other gas, negative values are an error.
In the port, the list is `GASES_WITH_EXTRA_GRADIENT_ADJUSTMENT` in `gridded.py`;
gases are added to it as they are ported.

Status: ported, identical to the original workflow.

## so2f2: extra negative-value adjustment

The same second adjustment of the latitudinal gradient as for hfc125 (see above).
It is needed in scenarios ln and vl.

Status: ported, identical to the original workflow.

## hfc4310mee: different names, and extra negative-value adjustment

The gas has a different name in each dataset:

- emissions file: variable `Emissions|HFC|HFC43-10`, unit `kt HFC4310/yr`
- after renaming to the names used in the workflow: `Emissions|HFC4310mee`
- concentrations: `hfc4310mee`

The latitudinal gradient is scaled with the emissions, which are found by their unit.
So, like the original workflow, the port looks for `hfc4310` instead of `hfc4310mee` in the unit
(`NAMES_IN_UNITS` in `inverse_emissions.py`).
The molecular mass in `constants.py` also uses `HFC4310` as unit.

It also needs the same second adjustment of the latitudinal gradient as hfc125 (see above),
in all 7 scenarios.

Status: ported, identical to the original workflow.

## c8f18: constant latitudinal gradient

The historical data has no latitudinal gradient pattern for c8f18
(no `c8f18_allyears-lat-gradient-eofs-pcs.nc` and no regression file in the Zenodo archive;
the original code says "we didn't save the data out").
The original workflow instead:

- takes the pattern from the published CMIP7 historical files:
  the 15-degree values minus the global mean, in December of the last historical year
- keeps its strength constant (equal to 1), i.e. the gradient does not change with emissions.

A comment in the original code says this only works because c8f18 has no seasonality
(otherwise the December values would include the seasonal cycle, not just the gradient).

This needs two more historical files, the monthly global means and the monthly 15-degree values,
which are the inputs `historical_concentrations_monthly` and `historical_concentrations_monthly_zonal`
in the configuration (only downloaded for gases with this exception).
In the port, the list is `GASES_WITH_CONSTANT_GRADIENT` in `latitudinal_gradient.py`.

Status: ported, identical to the original workflow.

## hfc134a, hfc152a, hfc23, hfc245fa, hfc32, hfc365mfc: one-box only for comparison

These gases are projected with MAGICC, harmonised to the historical concentrations.
The original workflow also projects them with the one-box model, "so we have a record of how much
the choice between MAGICC and one-box matters", but only up to the annual means:
nothing else uses the one-box projection.

In the port, the list is `GASES_FOR_COMPARISON_WITH_MAGICC` in `one_box.py`.
Until MAGICC is ported, the run only creates their one-box annual means
(`one-box-annual-mean.feather` in the interim folder), and no ESGF-ready files.

Status: one-box annual means ported, identical to the original workflow. MAGICC-based projection not ported yet.
