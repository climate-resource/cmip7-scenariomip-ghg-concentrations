# Exceptions

Gases that need special handling.
All of these come from the original workflow; the port keeps them so that the results stay identical.
They are listed here to discuss with colleagues whether they are still the right choices.

## c4f10, c5f12, c6f14, c7f16, cc4f8: no seasonality

There is no `<gas>_observational-network_seasonality.nc` in the Zenodo archive, and the historical concentrations
 seasonality is set to zero.
The future projections have therefore no seasonality either.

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

## so2f2: extra negative-value adjustment

The same second adjustment of the latitudinal gradient as for hfc125 (see above).
It is needed in scenarios ln and vl.

## hfc4310mee: different names, and extra negative-value adjustment

The gas has a different name in each dataset:

- emissions file: variable `Emissions|HFC|HFC43-10`, unit `kt HFC4310/yr`
- after renaming to the names used in the workflow: `Emissions|HFC4310mee`
- concentrations: `hfc4310mee`

The latitudinal gradient is scaled with the emissions, which are found by their unit.
So, like the original workflow, the port looks for `hfc4310` instead of `hfc4310mee` in the unit
(`NAMES_IN_UNITS` in `inverse_emissions.py`).
The molecular mass in `constants.py` also uses `HFC4310` as unit.

It also needs the same second adjustment of the latitudinal gradient as hfc125 (see above), in all 7 scenarios.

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

## hfc134a, hfc152a, hfc23, hfc245fa, hfc32, hfc365mfc: one-box only for comparison

These gases are projected with MAGICC, harmonised to the historical concentrations.
The original workflow also projects them with the one-box model, "so we have a record of how much
the choice between MAGICC and one-box matters", but only up to the annual means:
nothing else uses the one-box projection.

In the port, the list is `GASES_FOR_COMPARISON_WITH_MAGICC` in `one_box.py`.
The one-box annual means are saved as `one-box-annual-mean.feather` in the interim folder,
next to the MAGICC median (`magicc-median.feather`) and the harmonised MAGICC projection (`annual-mean.feather`).


## hfc134a, hfc152a, hfc245fa, hfc32: extra negative-value adjustment

The same second adjustment of the latitudinal gradient as for hfc125 (see above).
It is needed in all 7 scenarios, for each of these gases.

## n2o: convergence time, and two latitudinal gradient patterns

n2o is projected with MAGICC, harmonised to the historical concentrations, with two differences from the other gases.

**Convergence time.** The harmonised projection converges back to MAGICC's over 75 years,
instead of 3 lifetimes (which would be 327 years).
In the port, this is `CONVERGENCE_TIMES` in `harmonised_magicc.py`.

**Latitudinal gradient.** The gradient is the sum of two patterns instead of one:

- the strength of the first pattern is scaled with total n2o emissions.
  The slope comes from a regression on the historical data, calculated in the workflow
  (for other gases, it is read from the Zenodo archive).
- the strength of the second pattern is kept constant.

In the port, the list is `GASES_WITH_TWO_PATTERNS` in `latitudinal_gradient.py`.
The data behind the regression is saved as `latitudinal-gradient-regression.feather` in the interim folder.

Two details of the original code look unintended. The port keeps them so that results stay identical:

- **The regression starts in 1988.** The original code looks for the first year in which the strength changes
  (1990, it is constant before), but uses its position in the data, 1988, as if it were the year.
  So the regression includes two extra years in which the strength is still constant.
  Starting in 1990 instead would make the slope 21% smaller
  (a difference in the gradient of up to about 0.09 ppb in 2100, in scenario vl,
  and 0.12 ppb from 2300 on, in all scenarios).
- **The second pattern's strength is not constant in 2023.** The historical concentrations end in 2022,
  but the strengths go up to 2023. The second pattern's strength has its historical value in 2023 (-0.196)
  and goes back to the value of 2022 (-0.123) from 2024 on.

## ch4: convergence time, and two latitudinal gradient patterns scaled with fossil emissions

ch4 works like n2o (see above), with these differences:

- **Convergence time:** 60 years. The original code has no 3-lifetimes default for ch4 (no lifetime is set),
  and gives no reason for the choice (lifetime of methane is 12 years (simplifying a huge headache of a science question),
   so in this case we set a longer time).
- **Emissions for the latitudinal gradient:** the strength of the first pattern is scaled with fossil ch4 emissions,
  instead of total emissions. They come from a separate file, the input `fossil_emissions` in the configuration.
  In the port, the list is `GASES_SCALED_WITH_FOSSIL_EMISSIONS` in `latitudinal_gradient.py`.
  MAGICC still uses total emissions (so fossil emissions plus wetlands, rice, livestock, etc). I assume it's to split natural and anthropogenice? And other (non CO2 and CH4) gasses don't really have non-anthropogenic sources that change?

Of the two potential bugs described for n2o:

- **The regression start** has no effect. The strength first changes in 288, long before the emissions start (1750).
- **The second pattern's strength in 2023** has a larger effect than for n2o: it is 4.35 in 2022, 6.41 in 2023,
  and 4.35 again from 2024 on. This changes the gradient by up to 1.7 ppb, near the North Pole in July 2023.

## co2: convergence time, seasonality based on plants, and two latitudinal gradient patterns

**Convergence time.** 15 years. The original code gives no reason for the choice, and sets no lifetime for co2.

**Latitudinal gradient.** Two patterns, the first scaled with fossil co2 emissions, like ch4 (see above).

**Seasonality.** For other gases, the seasonality is scaled with the annual mean.
For co2, it is a fixed part plus a pattern whose strength changes over time:

- up to 2023, the strength comes from the observations
- from then on, it changes with the net primary production (NPP) of plants, which MAGICC calculates for each scenario
  (variable `CO2_CURRENT_NPP`, median over all runs).
  The slope comes from a regression on 1981-2023 (R² = 0.76), calculated in the workflow.

In the port, the list is `GASES_SCALED_WITH_NPP` in `seasonality.py`.
The NPP and the data behind the regression are saved as `magicc-npp.feather` and `seasonality-regression.feather`
in the interim folder.

Of the two potential bugs described for n2o:

- **The regression start** has no noticeable effect: the regression starts in 1750 instead of 1751,
  which changes the slope by 0.003%.
- **The second pattern's strength in 2023** changes too: it is 0.13 in 2022, 0.44 in 2023,
  and 0.13 again from 2024 on. This changes the gradient by up to 0.29 ppm, at 37.5 degrees north in July 2023.

## cfc11eq, cfc12eq, hfc134aeq: equivalent species

These are not gases, but groups of gases expressed as the concentration of a single reference gas
(cfc11, cfc12 and hfc134a): the concentration that has the same radiative effect as all components together.
Each component is weighted with its radiative efficiency
(`EQUIVALENT_SPECIES_COMPONENTS` and `GHG_RADIATIVE_EFFICIENCIES` in `constants.py`, code in `equivalent_species.py`):

- cfc11eq: 39 components, all the halogenated gases we publish except cfc12
- cfc12eq: 17 components, the gases with chlorine or bromine
- hfc134aeq: 23 components, the fluorinated gases without chlorine or bromine

So cfc11eq overlaps with the other two. To count every gas once, use either cfc12 and cfc11eq,
or cfc12eq and hfc134aeq.

- **They need all their components in the same run.** They are made from the components' published 15-degree files,
  so they are generated last. A configuration with an equivalent species but not all its components is an error.
- **References.** As in the original workflow, the files have the references of the reference gas only,
  not those of the other components, e.g. cfc11eq only has those for WMO (2022).
  For hfc134aeq, the extensions' files lack the reference that only applies to extensions.
  The original code has the comment "be more careful with references".
