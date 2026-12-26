# How generated data is checked against its profile, and two profiles diffed

[Check generated data](how-to/check-generated-data.md) and [Measure drift between two
profiles](how-to/measure-drift-between-profiles.md) run each command. This page says why each
measurement is what it is.

## A check compares two profiles, so the real rows are never read again

`data check PROFILE DATA` profiles DATA with `edges_from=PROFILE` and PROFILE's privacy policy and
`k_min`, then measures the new profile against PROFILE. Under the same policy, each field the new
profile writes is one PROFILE could hold, such as a ZIP column's prefixes under `healthcare`. The histograms and value lists then compare bin for bin.
`--against` is the one way a check reads real rows, and a section below covers it.
A check profiles DATA even where it is the very files PROFILE was made from, where `profile create`
would hand PROFILE back unchanged. So every metric is measured. DATA is typed with the detector packs PROFILE records, so a type one of them declares can
be confirmed. A column the engine generates as text from its `type_mix_fractions` is typed by its text in
any format, as PROFILE's text source was. So a Parquet column of `48213` and `abc` profiles as an
integer column holding a type mix, and its statistics are its integers', as PROFILE's are. A nested
field generated as text is profiled as text.

CSV or TSV a doppeldata write left `_manifest.json` beside is read in the dialect the manifest
records, header included, and no sniffer reads it. Files written with no header take their column
names from the engine, for the plan the manifest records: PROFILE's columns, less any partition
column, or under `cdc` the full load's record. So a headerless write checks as its headed twin
does. Sniffing would read such a file's columns as `column0` on, and fail every one as dropped.

`profile diff A B` measures B against A with the same metrics. B profiled with `--edges-from A`
carries overflow counts, so its boundary adherence and overflow can be measured. A B binned
afresh leaves `boundary_adherence` unmeasured, and every other metric measures it.

## A metric is a function from two profiles to values, and the registry is data

`doppeldata.profile_comparison.metrics.METRICS` lists each metric with its name, its summary, its
bound, its default threshold and its measurement. A measurement takes both profiles and yields a
value per column, or one for the table. The reports, `--thresholds` and the help of `data check`
and `profile diff` read the registry. So a metric added there reaches all three with no other
change, and that help is where each metric's summary and default threshold are listed. The
sections below give the reason behind each measurement that needs one.

The names follow SDMetrics where one exists. Its `KSComplement` is one minus the KS distance,
which `ks` bounds from below, and its `TVComplement` is one minus a categorical column's `tvd`.

## `ks` is the largest gap at the points the source profile states, a lower bound on the KS distance

A profile states its CDF at a few points and nothing between them. So `ks` reads each side only
there, and interpolates nothing.

- **The points are the source's quantiles, interior histogram edges and zero.** An edge pins the
  share below it, from the counts. Zero pins the share below it at `negative_fraction`, and through it
  at `negative_fraction + zero_fraction`. A p-quantile q pins less: the share below q is at most p, and the
  share through q at least p. So a value several quantiles share is one jump they all sit on.
- **Each side's share at a point is a range.** It is every share a CDF holding all of that side's
  stated points can have there. The gap at the point is how far apart the two ranges are, and zero
  where they overlap. `ks` is the largest gap over the source's points, read below each point and
  through it.
- **So `ks` is a lower bound on the KS distance between the two datasets.** How the generator
  fills the span between two stated points is its own choice. Values spread across a span the
  source left empty pass `ks`. Where the source's values are few, `distinct_ratio_delta` fails them.
- **The outer edges are left out.** A profile made without overflow folds the rows beyond its
  trimmed extremes into its outer bins. `boundary_adherence` measures those rows instead.
- **An interior edge is exact on the other side when that side was counted against the source's
  edges.** A check always counts it that way, and a diff does when B was profiled with
  `--edges-from A`. Otherwise the other side's share at the edge is the range its own points allow.
  Every rate and count is a share of the non-null values.

A sequence column draws nothing, so it holds its start and step at any row count and has no `ks`.
A date or timestamp column states no point on its CDF, so `tvd` measures its shares instead.

*Rejected:* reading both profiles through the generator's own inverse CDF. That reference proves
only that the sampler matches the CDF it built. A builder that drops a column's zero run draws data
matching what it built, so a check through it passes data the profile never described.

## `tvd` measures over the source's categories, or a date's months, weekdays and hours

A string or numeric column's categories are its `top_values`, and a boolean's are `true` and
`false`. A numeric column with a list is measured by `ks` too, because its quantiles still stand.
Every value the source does not list counts as one more category, so a value the other profile
lists and the source does not adds to that category's share.

- **A source value missing from the other's list may sit in its `other` share.** The other profile
  folds each value under its `k_min` rows into `other`. So a missing value is taken to hold its
  source share there, up to `k_min − 1` of the other's rows, while the `other` share has room. A
  list of hundreds of values checked at a few thousand rows then measures no fold as distance.
- **The value is the distance beyond what sampling puts between two profiles of one
  distribution.** A category of share `p`, counted over `n_a` and `n_b` values, lies about
  `sqrt(2/π · p(1 − p) · (1/n_a + 1/n_b))` apart by chance, and never more than `2p`. Half the sum
  of those over every category, `other` included, is subtracted, and the value is never below 0.
  So a correct draw of a list of hundreds of values passes at ordinary row counts, and a draw moving
  a tenth of its rows onto one value still fails.

A date or timestamp column's shares are `month_fractions`, `weekday_fractions` and `hour_fractions`. Its `tvd` is the
largest of their three distances, over those both profiles hold. It cannot see a shift inside one
hour or one month. `gap_fraction` is not measured, because which days are empty is a seeded draw no
profile records.

## `null_fraction_delta` and `zero_fraction_delta` subtract the gap sampling puts between two rates

A null rate is a share of every row, so it is `tvd` over two categories, null and not null. Two
profiles of one rate `p`, over `n_a` and `n_b` rows, lie about
`sqrt(2/π · p(1 − p) · (1/n_a + 1/n_b))` apart by chance. That is subtracted, and the value is
never below 0. A zero rate is a share of the values not null, so its `n` counts those.

A profile stating no `dataset.rows`, such as one expanded from a dict of fakes, adds no term.
Its rate is the parameter itself. So a correct 5% null column drawn at 1,000 rows passes the
default threshold on most seeds, where the raw difference failed about one seed in seven. A column
whose rate rose from 0 to 5% still fails.

## `boundary_adherence` is read from the overflow counts

The profiler sets a histogram's outer edges at the trimmed extremes, or half a unit beyond them in
an integer column. The `k_min` floor merges only interior bins, so a frozen profile's outer edges
are still the source's. The adherence is `1 − (rows_below + rows_above) / (rows_below + Σ bin_rows + rows_above)` of the
other profile's histogram.

- An overflow of 1 to `k_min − 1` rows is written as 0, so adherence overstates by at most
  `2 · (k_min − 1)` rows.
- **The threshold is lowered by the share of values the source's own extremes leave beyond
  them.** The privacy floor puts a trimmed extreme at rank `k_min` from its end. So up to
  `k_min − 1` of the source's values lie beyond each one by construction. `exact` extremes leave
  none, and neither does a profile under policy `none`, whose extremes are the minimum and maximum.
  A check cannot ask for more adherence than the profile's construction allows. So the row is
  judged at `threshold − 2 · (k_min − 1) / values`, over the source's values not null, and reports
  that threshold. Its value stays the share inside.
- **The credit shrinks with the source's rows.** At the default `k_min` of 11 it is 0.1 at 200
  values, 0.01 at 2,000, and 6 in a million at 3.4M. A 200-row source can hold several percent of a
  column beyond its own trimmed extremes, more than the 1% the default threshold allows.
- A histogram not counted against the source's outer edges carries no `overflow` that
  measures them, so the column's `boundary_adherence` is unmeasured.

## `distinct_ratio_delta` measures a column against the range both readings of its profile allow

The ratio is a column's distinct count over the rows it was counted over. A ZIP column written as
`string.prefixes` counts its distinct prefixes, and the generated data is profiled under the
source's policy, so both readings count prefixes. One profile cannot show
whether a column keeps that ratio at another size or keeps its count. So the generator holds the
ratio, and the check accepts either. With N source rows holding D distinct values, and n rows
checked:

- **Below N**, the ratio may run from the source's, held, up to what a random sample of n source
  rows holds where each value fills an equal share: `D · (1 − (1 − n/N)^(N/D)) / n`.
- **Above N**, it may run from `D / n`, the count saturated, up to the source's.
- **The value is how far the observed ratio falls outside that range**, relative to its nearer end,
  and 0 inside it. At n = N both ends are the source's ratio, so the value is the relative change
  in ratio.
- **The row's expected ratio is the one the value is measured against.** It is the observed ratio
  inside the range, and the nearer end outside it. So `Expected` and `Observed` differ exactly where
  the value is above 0, and the value is their gap relative to `Expected`. At n = N it is the
  source's ratio.
- **The threshold is never finer than one value.** A distinct count is whole. A relative bound of
  0.1 on a count under 10 is finer than one value, so it would forbid any miss, and no independent
  draw over a share of a few rows promises an exact count. So the row is judged at the larger of
  the threshold and 1.5 values of the nearer end's count, and reports that threshold. The half
  value is there because the end's count need not be whole, as a stated ratio carries four
  significant digits.
- **That lets a column under 10 values miss one entirely.** `tvd` and the listed shares still catch
  a missing value holding a real share, so only a value of a few rows slips past both.

So the range widens as n moves from N, the same lower-bound stance `ks` takes. A column that drifts
toward either reading passes, and only a count outside both fails. A few-valued column's lower end
falls near zero at a small n: a 5-value column in 100,000 rows, checked at 2,000, passes holding
anywhere from 0.1 to 5 values. `tvd` is what checks its values there.

`data check` reads a list stating `recoded_values` at the values it lists. The privacy floor recoded
the rest, fewer than `k_min` rows together, into the modal value, so data generated from the list
holds no others. So D and the source's ratio are the listed values', and so is the report's
`expected`. `profile diff` compares two profiles of data, so it reads each at its own count, and two
profiles of one source differ by 0. April 2024's taxi `congestion_surcharge` lists 3 of its 5
values, and the check expects 3:

```bash
doppeldata profile create yellow_tripdata_2024-04.parquet --out april.profile.yaml
doppeldata data generate april.profile.yaml --rows 3514289 --seed 0 --out april-generated/
doppeldata data check april.profile.yaml april-generated/
```

Every kind of column is measured. A float column whose source holds cents, generated as continuous
values, shows nowhere else: its quantiles and histogram shares match. A date range collapsed to a
few days shows here too.

## `correlation_worst_pair_change` and `conditional_kl` measure the dependence the generator draws

Both read the pairs PROFILE states. The check's profile freezes those pairs, so it states each
one again however weak it measures. Each metric writes one row per copula group or conditional
table, naming its columns in `column` and `paired_with`.

- **`correlation_worst_pair_change` is the change in a Spearman correlation within one Gaussian
  copula that lies furthest past what it is held to.** The library plans PROFILE through the engine, which
  names each group, so the metric measures exactly the pairs the generator draws together. A
  Spearman pair outside every group, such as one holding a derived column or a timestamp, is not
  measured. The row names the pair, with `expected` and `observed` its two values and `threshold`
  what it was held to.
- **A pair is held to its own sampling spread where that is more than the threshold.** PROFILE and
  the check each measure a pair on a sample, so two samples of the same data state it apart. The
  check estimates how far by the infinitesimal jackknife:
  1. Each column is read as its mid-distribution function over the rows holding both: its mean
     rank less a half, over the rows.
  2. Each row's influence on Spearman's ρ is its own term in the rank covariance and the two
     variances, plus what it moves every other row's term, combined by the quotient rule.
  3. V is the mean squared influence, over the check's sample. The change's standard error is
     √(V/n_a + V/n_b), with n_a the `sample_rows` PROFILE states for the pair and n_b the check's.
  4. The pair is held to z of those standard errors, or to the threshold where that is more.

  V is the generated data's, standing for PROFILE's too. The check asks whether the generated rows
  could be a sample of the source, and under that both share one V. A PROFILE stating no
  `sample_rows`, as one written by hand does, holds each pair to the threshold alone.
- **z is the two-sided Bonferroni bound at the family-wise level `CORRELATION_FAMILY_LEVEL` over
  the group's stated pairs, and never under `CORRELATION_STANDARD_ERRORS`.** The row reports the
  group's worst pair, so z bounds a maximum over m pairs: the normal quantile at 1 − level/(2m).
  Over few pairs that quantile falls below the floor, the standard errors the repo's other
  tolerances hold, so the floor stands there. The level is a stated choice, the textbook
  family-wise one, and no data decided it.
- **A sparse or tied pair is where the spread acts.** A claims column of later line amounts is
  zero on most rows, so its ranks are mostly ties and carry little of the pair's order. Such a
  pair's value spreads far more over samples of the source than 1/√n, because zeros tie most
  ranks. The source fails the threshold against its own profile there, and passes under its
  spread.
  - *Rejected:* a standard error from the rows alone, about 1/√n. Both amounts are held on every
    sampled row, so it counts each row as a full one, and the ties go unread.
  - *Rejected:* crediting the source's own distance from itself, as `ks` credits trimmed
    extremes. A credit moves the group's one threshold, and each pair's spread is its own.
- **`conditional_kl` is the Kullback-Leibler divergence of each given value's shares from
  PROFILE's, weighted by the given value's share of PROFILE's rows, and summed.** The child values
  a row does not list count as one more value. The other profile's shares are smoothed by
  `KL_SMOOTHING`, so a value it holds no row of costs a bounded amount. `worst_given_value` names
  the given value adding most.
- **A check counts each cell of PROFILE's tables, whatever its rows.** The check's profile writes
  its tables under PROFILE's floor. That floor leaves out a cell under `k_min` rows. It also drops
  a child value whose rows outside the kept cells number 1 to `k_min - 1`. So a few generated rows
  of a value under another given value cost the table cells the draw matched. The smoothing then
  reads a close draw as a divergence. The check instead counts each table PROFILE states over
  every row, cell for cell. The metric reads those shares. They stay out of the check's profile,
  which remains one PROFILE could hold. Only the divergence and a given value PROFILE already
  lists leave the check. So no cell's count is written or reported. A frozen value list
  keeps its floor, because a column's `overflow` change reports the share of values outside it.
  `profile diff` reads B's tables as B states them, since B is a file that keeps the floor.
- **A check measures the generated data's correlations on `CHECKED_DEPENDENCE_SAMPLE_ROWS`, ten
  times PROFILE's sample.** PROFILE states each Spearman value from a seeded sample of
  `FIT_SAMPLE_ROWS`. A second sample that size would double the variance of the change. Ten times
  the rows adds a tenth of PROFILE's, within 5% of the spread every generated row would give.
  Every row would cost a sort of every row per ranked column on a large Spark output. The fits
  read a sample of `FIT_SAMPLE_ROWS` of those rows.

300,000 rows generated from the committed fixture pass both, in a row per copula group and per
conditional table. The fixture holds lists, which CSV cannot, so the write names Parquet:

```bash
profile=crates/core/tests/every-column-kind.profile.yaml
doppeldata data generate $profile --rows 300000 --format parquet --out generated/
doppeldata data check $profile generated/ --json \
  | jq -c '.metrics[] | select(.metric == "correlation_worst_pair_change" or .metric == "conditional_kl")
           | {metric, column, paired_with, worst_given_value, value, passed}'
```

```json
{"metric":"correlation_worst_pair_change","column":"copula_amount","paired_with":"copula_weight","worst_given_value":null,"value":0.0033,"passed":true}
{"metric":"correlation_worst_pair_change","column":"repaired_surcharge","paired_with":"repaired_levy","worst_given_value":null,"value":0.0359,"passed":true}
{"metric":"conditional_kl","column":"channel","paired_with":"region","worst_given_value":"north","value":0.0010055,"passed":true}
{"metric":"conditional_kl","column":"top_values_with_indexed_other","paired_with":"flag","worst_given_value":"true","value":0.00000161354,"passed":true}
{"metric":"conditional_kl","column":"drawn_given_a_float","paired_with":"listed_float_given","worst_given_value":"-1.0","value":0.0000153646,"passed":true}
{"metric":"conditional_kl","column":"top_values_with_one_beyond_the_extremes","paired_with":"listed_float_given","worst_given_value":"-1.0","value":0.00000411754,"passed":true}
```

Shuffling `channel` across those rows, with Polars' `shuffle(seed=1)`, fails its `conditional_kl`.
Shuffling `copula_weight` the same way fails its group's `correlation_worst_pair_change`:

```json
{"metric":"conditional_kl","column":"channel","paired_with":"region","worst_given_value":"north","value":0.0892744,"passed":false}
{"metric":"correlation_worst_pair_change","column":"copula_amount","paired_with":"copula_weight","worst_given_value":null,"value":0.400634,"passed":false}
```

*Rejected:* a row per pair for `correlation_worst_pair_change`. A copula holds its pairs through
one matrix, so one pair drifting moves the group, and the row names the pair furthest past what
it is held to.

## Three metrics measure the files against the source's layout, scaled to the rows checked

A source profile with a `source.layout` gets three metrics, one statistic each. Each value is a
relative change, as `distinct_ratio_delta`'s is, and each defaults to at most 0.10.

- **`files_delta` is the file count's change.** The count expected is the source's scaled to
  the rows checked. So a check at the profile's row count holds the source's file count, and one at
  a tenth of it holds a tenth.
- **The file count expected is never under one file for each partition the rows can fill.** A
  partitioned writer writes a file for every combination of the keys' values. So the count is at
  least the product of each key's value count, or the rows checked where those are fewer.
- **`rows_per_file_delta` is the median rows per file's change**, against the source's, or the
  rows checked over the files expected where that is fewer.
- **`partition_fraction_delta` has a row per Hive key the source lists value shares of.** Its value is
  the largest change in one value's share of rows. A value the data lacks has a share of 0, so its
  change is 1.
- **Data whose profile records no layout leaves each of the three unmeasured**, as a table in
  memory does. A source profile with no layout, as a hand-written one may be, gets none of them.
- **A write to one file leaves all three unmeasured where its manifest records it.** `--out
  generated.csv` asks for every row in one file, whatever the source's layout. The manifest beside
  the file records it under `one_file`. So each of the three decides nothing, and its `unmeasured`
  names the file. The report's `data` holds the manifest's `dataset_sha256` and `one_file`.
- **The manifest marks the write, never the path.** One file read with no manifest is scored. A
  real single file checked against a profile of many files is layout drift. Where a layout metric
  fails on one file read with no manifest, the report and the refusal both say that
  `--manifest-beside`, or `manifest_beside=True`, marks a write to one file.

*Rejected:* a `doppeldata.one_file` key in each Parquet and Arrow file's metadata, marking a write
to one file. The engine writes the file as a staged part, which Python then moves into place. So
the engine never knows the name the key would record. A CSV has nowhere to carry it either.

## `malformed_fraction_delta` compares the rejected rows by type, only where the data was written broken

A CSV or TSV source profile recording malformed rows gets one table row. It takes the change in
the share of rows rejected, and the change in each `source.csv.malformed.type_fractions` share the source
records. Its value is the largest of them, divided by the source's malformed rate. It defaults to
at most 0.20.

- **Each change is divided by the whole rate, not the type's own share.** A type rejecting a
  handful of rows would otherwise decide the row on sampling noise.
- **Data written without `malformed_rows` passes the row with no value.** Its `unmeasured` says no
  perturbation asked for malformed rows, and it decides nothing. So a plain generation from a
  profile of broken files passes its check, and the report prints the row on its own line with that
  reason.
- **Data written under `malformed_rows` with no `fraction` is compared.** The op reproduced the source's
  shares, so the row checks it did.
- **Data written under named `kinds` skips the row**, and `distinct_ratio_delta` and `tvd` on every
  column. Those kinds replace the source's, and a broken row adds values to the column it breaks.
  An `embedded_newline` in `status` reads back as a new category, which moves both.
- **Data the other profile reads as neither CSV nor TSV leaves the row unmeasured**, because no
  reader rejected its rows.

*Rejected:* each type's change relative to its own share. A 200,000-row source rejecting 0.01% of
its rows as `unquoted_value`, reproduced at seeds 1 to 6, scored up to 0.23 and failed seed 5.
Relative to the whole rate, the same six scored at most 0.04.

## A bundle is checked table by table, then each relationship by its fan-out, orphans and busiest parents

[Generate related tables](how-to/generate-related-tables.md) runs one. Each table under
`<data>/<table>/` is checked against its own profile, as one table is, parents first. The report then counts each relationship's child rows per parent key over the generated
tables, by the join the profiler runs. `check()` takes a `Bundle` and returns a
`BundleCheckReport`, `doppeldata schemas show bundle-check`.

- **`fanout_ks` is `ks` read over child rows per parent key.** The stated points are the fan-out's
  quantiles. The generated side is exact, counting a parent no child names at 0.
- **`orphan_fraction_delta` is the generated orphan rate's distance from `orphan_fraction`.** The share is
  of child rows, and a relationship stating none states 0.
- **`top_fraction_delta` is the furthest of each stated `top_fractions` from its share.** The share is of
  child rows that name a parent. A bundle at scale 0.5 compares the top 5 parents with the stated
  `top10`, so the same fraction of parents is held. The scale is the one the root manifest records.
  A rank falling on a fraction of a parent takes that fraction of the next parent's rows. One
  falling below one parent is not compared.
- **The three are set under `defaults` in a thresholds file, never under `columns`.** Each
  measures a relationship between tables, so no column names it.
- **A column a relationship draws skips every metric comparing which values it holds.** That is
  `ks`, `tvd`, `zero_fraction_delta`, `boundary_adherence`, `correlation_worst_pair_change` and
  `conditional_kl`. Its row passes with `drawn_by` naming the relationship. The relationship
  deals out its parent's keys, so the values follow the parent's table rather than the child's
  profile. Its null rate and distinct values are still checked.
- **A relationship the plan sets aside decides nothing.** Its rows say why, as a composite key's
  single-column part that the composite draws.
- **A scenario writing a foreign-key column, or the parent's key column, skips the relationship's
  metrics**, with `skipped_by` naming the perturbation.
- **A bundle's data written under other scenarios is refused.** The root manifest's
  `scenario_sha256` must equal the SHA-256 of the scenarios given.
- **A root holding `_manifest.partial.json` is refused**, as a table's is, because its write
  stopped or is still running.
- **One table of a bundle checks on its own, under the scenario naming it.** Its manifest's
  scenario is the bundle's map, and the check compares that table's entry with the scenario given.
- **A bundle takes no `--against`, `--against-sample` or `--html`.** Each scores or draws one
  table.

*Rejected:* measuring a drawn key column's values against its child profile. Every correct bundle
would fail it, because its values are its parent's keys.

## A metric the other profile cannot supply is a row with no value

Where the source states what a metric compares and the other profile holds nothing to compare it
with, the report holds the metric with a null `value` and the reason in `unmeasured`. A column
under `k_min` values holds no quantiles, so a check of 10 rows leaves `ks` unmeasured. A check of
an empty file leaves nearly every metric unmeasured.

- **A check fails the row.** A check vouches for the data, so a statistic the data cannot supply
  is one it cannot vouch for. Zero rows and 10 rows both exit 3.
- **A diff lists the row and passes it.** A diff reports what changed between two profiles. A B
  binned afresh carries no overflow, so its `boundary_adherence` is unmeasured, and `profile diff`
  prints one notice naming `--edges-from A`.
- **A check under a scenario passes a metric a perturbation moves.** Its row has a null `value`
  and `skipped_by` naming the perturbation's id. [scenario-overlays.md](scenario-overlays.md) lists
  which metrics each op moves.

*Rejected:* a separate list of skipped metrics. A reader would join two lists to see one column.

## A check fails on a column the data adds, drops or retypes, and a diff on any changed field

A column's kind is the profiler's `ColumnKind`, read back from the `logical_type` it wrote, with an
Arrow decimal type telling a decimal from a float.

- **A check fails** on a column the data adds or drops, or holds as another kind or semantic type.
- **A list's element and a struct's fields are compared as a column is.** A change's `column` is the
  nested path, such as `lines.element.code`, and its `field` the pointer into the profile, such as
  `/columns/1/list/element/struct/fields/0/semantic/type`. A nested column of a source other than
  JSON carries only its Arrow type, so only that type is compared there. A list or struct that one
  profile states no nested columns for has none compared, and neither does a list holding no element
  on either side.
- **A check lists and passes a key only some of PROFILE's objects hold, where DATA holds it nowhere.**
  A write of few rows may draw the key for none of them, and a JSON writer then leaves it out. A key
  every object holds still fails.
- **Sampling alone rarely changes a semantic type.** DATA keeps PROFILE's typing of a column unless
  a validator's share clears its cut by a sampling margin. [How a column is given a semantic
  type](semantic-types-and-detector-packs.md) gives the margin. So a column whose share sits within
  the margin of the cut keeps PROFILE's typing. It keeps counting whole values rather than a ZIP
  code's prefixes, and is listed as a passing `semantic_type_changed`. Data whose share clears the
  margin still fails, as a ZIP column generated as free text does.
- **A check lists and passes a change a writer alone causes.** A Parquet write given
  `timestamp_unit` casts every timestamp column to that unit, and no unit reproduces a source's
  INT96. Data written as CSV or JSON reads back at the text reader's types, so an `int32` column
  profiles as `int64`, and a decimal as a float. A string column whose text the reader types as
  another kind passes too, as a CSV's 16-digit card numbers read back as integers.
- **A semantic type change passes where no detector pack both profiles ran declares the type.** A
  hand-written profile may carry any type, and one no pack declares is found in no data. A
  column's `semantic.pack` names the pack, and in a check the packs it ran name it for a column
  that does not.
- **A check passes a type change on a type a code list decides**, where the two profiles record
  different contents for that list. A check profiles generated data without the list, and
  generated codes are drawn from the type's hint rather than the list.
- **A check under a scenario passes a change on a column a perturbation writes.** Its message
  names the perturbation. That covers a column a schema drift adds or renames, and the `ingest`
  column a late arrival adds.
- **A diff fails on every other changed field.** That covers a changed Arrow type or kind, which
  there means the source itself changed. It also covers a column with more than `OVERFLOW_SHARE`
  of its values outside the edges or value list frozen from A, a CSV dialect setting under
  `source.csv.writer` that changed, and a partition key B adds. The rest of `source.csv`, such as the malformed rows
  and the sniffers' confidence, describes the files rather than a setting a writer takes, so a diff
  does not compare it. The tool versions and packs a profile records are how it was made, so a diff
  compares none of them.

## `--against` scores the data against the real data by SDMetrics' definitions, and decides nothing until a threshold is set

Someone who holds the real data can score the generated data against it too:
`data check PROFILE DATA --against REAL_DATA`. Each score in `real_data_scores.SCORES` joins the
report's `metrics`, and `data check --help` prints each one's summary and reference threshold.

Each score follows its definition in SDMetrics 0.32.0, under the same name: `sdmetrics.single_column`
and `sdmetrics.column_pairs`, documented at <https://docs.sdv.dev/sdmetrics>. doppeldata computes
them in Polars and imports no SDMetrics. On the same samples, each matches SDMetrics' value to a
double's rounding.

Three scores sit beside a profile metric of a like name, and compare another thing:

| Profile metric | Score | What the score compares |
| --- | --- | --- |
| `ks`, at most | `KSComplement`, at least | 1 minus the Kolmogorov-Smirnov distance between the two samples' values. `ks` reads the profile's quantiles. |
| `tvd`, at most | `TVComplement`, at least | 1 minus the total variation distance between the two samples' category shares. `tvd` reads the profile's value list. |
| `boundary_adherence`, at least | `BoundaryAdherence`, at least | The share of the data's values inside the real sample's minimum and maximum. `boundary_adherence` reads the profile's outer histogram edges, and lowers its threshold by the share its trimmed extremes leave beyond them. |

- **REAL_DATA is read as DATA is**, through the profiler's readers. So `--against` reaches every source
  `profile create` reaches, and a CSV or JSON side is typed as `profile create` types it.
- **Each side is a seeded random sample of `--against-sample` rows.** A sample's KSComplement sits
  close enough to the full table's that scoring every row buys nothing. The larger sample is cut to
  the smaller's rows, and `against.scored_rows` says how many each side's scores read.
  `--against-sample` and `--html` exit 2 without `--against`.
- **DATA is listed again once its sample is read.** A file that changed between DATA's profile and its
  sample exits 3. The profile metrics and the scores would otherwise read two tables.
- **The profile decides which columns are scored.** A numeric, date or timestamp column is continuous,
  except a sequence, which draws nothing. A boolean, and a string the profile lists the values of, is
  categorical. A string with no value list, an identifier or free text, is left out.
- **A column the profile types as an identifier or sensitive is left out too**, and so is one its
  privacy policy holds to more than `k_min`, such as a date under `healthcare`. The HTML prints a
  scored column's real extremes and categories, so it shows only what the policy lets the profile
  state. A profile with no scored column exits 2 on `--against`, and so does real data holding none of
  them.
- **A scored column one side lacks gets an unmeasured row.** It fails only where it decides.
- **Every timestamp is read in microseconds on both sides.** SDMetrics compares a timestamp's integer
  count, so a real side stored in nanoseconds against generated microseconds would score 0.
- **A continuous pair is scored by CorrelationSimilarity, and a pair holding a categorical column by
  ContingencySimilarity.** That is the split SDMetrics' own quality report makes. ContingencySimilarity
  cuts a continuous column at equal-width bins of the real values' range, as SDMetrics'
  `continuous_column_names` does. The quality report bins each side over that side's own range instead.
- **CorrelationSimilarity compares Spearman's coefficient, not SDMetrics' default Pearson.** One
  extreme real value swings Pearson's from sample to sample. `against.correlation` names the
  coefficient.
- **The pairs grow quadratically.** n scored columns make n(n − 1)/2 pairs, so a wide table's pairs
  dominate the run.
- **A score decides nothing until a thresholds file sets its threshold.** A pair score measures a
  dependence the generator reproduces only where the profile states it: a Spearman pair, a
  conditional table or quantiles, or a derived column. A pair the profile does not state is drawn
  independently. So a round trip that passes every profile metric can still miss the reference on
  a pair too weak to state.
- **A score that decides nothing passes.** Its row carries `decides: false`, and its `threshold` is the
  score's reference. The Markdown's "Meets it" column says whether its value meets it.
- **Where `--thresholds` sets a score's threshold, for its column or under `defaults`, the row
  decides.** A pair score is set under `defaults` alone, so one threshold gates every pair. A
  thresholds file exits 2 when it sets a pair score under a column, or sets any score for a check
  without `--against` or for `profile diff`.
- **A row is named by its `metric`, `column` and `paired_with`.** A pair score's `column` is the pair's
  first column in the profile's order, and `paired_with` its second. A single-column row has no
  `paired_with`.
- **The report holds scores, never a row.** `against` names the real data, its row count and listing
  fingerprint, the rows scored and the coefficient. A CorrelationSimilarity row's `expected` and
  `observed` are the real and generated coefficients.

*Rejected:* scoring through SDMetrics itself. Importing `sdmetrics.single_column` or
`sdmetrics.column_pairs` loads copulas, which is under the Business Source License 1.1, and its use
grant excludes a synthetic data creation service.

## The HTML shows the two samples side by side, holding the real data's extremes and categories

`--html FILE` writes the samples the scores read, column by column, through sweetviz's `compare`.
It shows each numeric and temporal column's smallest, largest and most frequent real values, and
each categorical column's real categories. So it is a view for someone who already holds the real
data, and is not for sharing. It renders no row: sweetviz has no table of rows, and the frames hold
only the columns a score reads. So no column the scores leave out reaches it.

- **sweetviz is declared nowhere.** `--html` without it exits 2 with one line naming it, before any
  row is read.
- **A FILE that cannot be written exits 2 before any row is read**: a directory, a file in a missing
  directory, or one without write access.
- **A write that fails partway exits 3 naming the error**, and prints no report.
- **It renders from the sample**, because sweetviz's pairwise associations grow faster than the rows.

*Rejected:* fg-data-profiling's comparison report. It renders real rows in three places: a head and
tail sample unless `samples=None`, the most frequent duplicate rows unless `duplicates=None`, and each
categorical column's first five rows. No setting turns off the third for the HTML. Its `redact`
setting reaches only the JSON export, and hides the category names too.

## A failed check exits 3, drift exits 1, and a verb that could not finish exits 3

Nothing in doppeldata changes the data it checked, so a failed check needs a person, and exits 3.
Drift between two months of one dataset is expected, so `profile diff` exits 1, as `diff` does.

- **A check whose scenario's expectation misses its bounds exits 3**, as a failed metric does.
- **A check or a diff that could not finish exits 3**, from a refused S3 listing to a crash. It
  needs a person too, and 1 then means drift and nothing else. `data check` leads with
  `E-DATA-024` and `profile diff` with `E-PROFILE-031`, then the issue that stopped it.
- **No answer from S3 exits 4**, because the next run can succeed with nobody acting.
- **A missing file, an unreadable profile, an invalid scenario or a bad thresholds file exits
  2.** So does DATA holding
  `_manifest.partial.json`, because the write there stopped or is still running.
- **DATA holding a fault the profiler cannot read back as one table exits 2**, in one line naming
  the kinds, before any row is read. The engine's fault kinds say which, by format:
  - In CSV and TSV, `header_drift`, `mixed_line_endings` and `wrong_delimiter`. The profiler reads
    every file in one dialect and header.
  - In JSON and NDJSON, `truncated_line`, `json_unbalanced` and `json_layout_mix`. The profiler's
    JSON read stops at a record it cannot parse, and at one that is not an object.
  - In Parquet, every `parquet_` kind. The profiler reads every file under one Arrow schema.

## The report's shape does not change when a scenario applies

The check report holds `scenario`, null without one, and `expectations`, empty without one.
`verified` covers the expectations and is true when none are declared, while `passed` covers every
metric and column change. A scenario fills those fields, so a script reading the report reads the
same shape either way.

- **`scenario` holds the scenario's `name` and `sha256`.** Several composed are named together, joined
  by `+`.
- **`profile` names the profile as given.** The data is measured against it patched, so a null
  rate the scenario's patch sets is the one expected.
- **Each expectation is a row of its metric, column, bounds, measured value and `passed`.** An
  expectation the data cannot measure, such as on a column it lacks, has a null `value` and fails,
  with `unmeasured` saying why.
- **A metric's `value` is null for one of two reasons.** `unmeasured` says why the data cannot
  supply it, and `skipped_by` names the perturbation that moves it.

The JSON Schemas are derived from the core crate's `profile_comparison`
model, and `doppeldata schemas show check` and `schemas show diff` print them.

*Rejected:* one report model for both verbs. A diff has two profiles and no data, so `profile` and
`data` would each mean something else there.
