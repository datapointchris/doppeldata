# How fast doppeldata generates and writes

`task bench` prints the engine-against-numpy table on this page. No workflow runs it, because timing
on a shared runner is noise.

## The engine meets every speed target it can be measured against

The targets are for a 16-thread machine. They follow from the comparison in
[python-profiler-rust-generator.md](python-profiler-rust-generator.md). A missed target is an engine
defect.

| Target | Measured | Result |
| --- | --- | --- |
| At least 2M rows/s per core, end to end to ZSTD Parquet, on a mixed-type table | 3.21M to 3.30M on one thread | met |
| At least 10M rows/s end to end on 16 threads | 17.3M to 18.8M | met |
| At least 25M rows/s generating alone on 16 threads | 58.8M to 72.6M | met |
| At least 5M values/s per core for a semantic string column | 6.25M to 7.06M names on one thread | met |
| A Gaussian-copula group or a conditional table at most twice the time of sampling its columns independently | a 4-column copula 1.73 to 1.86 times, a conditional table 1.11 to 1.35 times, on 16 threads | met |
| At least 12M rows/s generating alone on 16 threads, with a 4-column copula | 32.1M to 33.1M | met |

## Every local table comes from one profile at ZSTD level 1, on one shared 16-thread machine

- **The machine is an AMD Ryzen 9 6900HX, 8 cores and 16 threads, shared with other builds and
  tests.** The one-minute load average stayed between 4.2 and 6.5. The bench table records it
  before and after each arm.
- **The population is the bundled `eight-columns` profile, 10M rows, seed 42.** Its columns are a
  sequential id, a lognormal amount, a Poisson quantity, a Zipf-weighted category of 50 values, a
  uniform 2025 timestamp, a Bernoulli flag, a normal score with 5% nulls and a random 10-character
  code.
- **Every write is 1M-row Parquet files, one row group each, ZSTD level 1, unless a row says
  otherwise.** Level 1 is also the engine's default.
- **Each row is one untimed run, then the lowest and highest rate of five timed runs.**
- **The versions are doppeldata 0.10.0, Rust 1.99.0, the parquet crate 59.3.1, the fake crate
  5.1.0, CPython 3.13 with the GIL, numpy 2.5.4, pyarrow 26.0.0, Faker 40.43.0 and Mimesis 22.2.0.**
  `uv sync` built the extension with cargo's release profile. The bench scripts pin the Python
  packages.

## On 16 threads the engine writes Parquet over twice as fast as numpy with pyarrow

`task bench` printed this:

| Arm | Threads | Work | Per second, range of 5 runs | Output | Load average, before and after |
| --- | --- | --- | --- | --- | --- |
| engine 0.10.0, `sd.generate` | 1 | generate 10M rows | 7.81M to 8.68M | — | 5.3 to 5.3 |
| engine 0.10.0, `sd.generate` | 16 | generate 10M rows | 58.8M to 72.6M | — | 5.3 to 5.3 |
| engine 0.10.0, `data generate` | 1 | write 10M rows as ZSTD-1 Parquet | 3.21M to 3.3M | 337.8 MB | 5.3 to 4.9 |
| engine 0.10.0, `data generate` | 16 | write 10M rows as ZSTD-1 Parquet | 17.3M to 18.8M | 337.8 MB | 4.9 to 5.9 |
| engine 0.10.0, `data generate` | 1 and 16 | SHA-256 of every run | identical | 8b52936ac81e2247 | — |
| numpy 2.5.4 + pyarrow 26.0.0 | 1 | generate 10M rows | 4.33M to 4.4M | — | 5.9 to 5.5 |
| numpy 2.5.4 + pyarrow 26.0.0 | 1 | write 10M rows as ZSTD-1 Parquet | 2.52M to 2.6M | 337.8 MB | 5.5 to 4.4 |
| numpy 2.5.4 + pyarrow 26.0.0 | 16 | generate 10M rows | 9.11M to 10.9M | — | 4.4 to 4.4 |
| numpy 2.5.4 + pyarrow 26.0.0 | 16 | write 10M rows as ZSTD-1 Parquet | 6.72M to 7.89M | 337.8 MB | 4.4 to 4.9 |
| Faker 40.43.0, `name()` | 1 | 200,000 names | 16k to 18k | — | 4.9 to 6.5 |
| Mimesis 22.2.0, `full_name()` | 1 | 200,000 names | 555k to 601k | — | 6.5 to 6.5 |
| engine, `name` provider | 1 | 200,000 names | 6.25M to 7.06M | — | 6.5 to 6.5 |

- **On one thread the engine writes 1.2 to 1.3 times as fast.** Generating alone, it is 1.8 to 2.0
  times as fast. The encoder's share of each write narrows the gap.
- **On 16 threads it writes 2.2 to 2.8 times as fast, and generates 5.4 to 8.0 times as fast.**
  numpy's pool scales 2.6 to 3.1 times on the write, and the engine 5.2 to 5.9 times.
- **Ten files are ten tasks, so six of the sixteen threads sit idle in both write arms.**
  Generating alone splits the rows into 65,536-row blocks, which keep every thread busy.
- **The twelve engine writes, six at each thread count, hash the same.** `engine_throughput.py`
  fails when any two differ.

What each arm holds:

- **The engine arm runs doppeldata and nothing else.** `sd.generate` is timed around the call, and
  builds one Arrow table of every row. `doppeldata data generate` is timed by its manifest's
  `elapsed_ms`, from preparing the destination to writing the manifest. So the interpreter's start
  and the CLI's imports fall outside it.
- **The control runs no doppeldata code.** `numpy_throughput.py` draws each file's columns with
  numpy, builds a pyarrow table, and writes it with pyarrow on a pool of `--workers` threads. It is
  timed around the pool. Generating alone builds each table and drops it.
- **The two arms encode with different Parquet writers.** The engine's is the Rust parquet crate.
  pyarrow's is Arrow C++. Both dictionary-encode and fall back to plain, and their files differ by
  19 KB in 338 MB. Past codec, level, file rows and row groups, each keeps its own defaults, such as
  which statistics it writes. So the write column measures a writer as well as a generator.
- **The values differ.** The control draws each column from numpy's distributions. The engine
  samples the profile's fitted families, quantiles and top values, from a stream per column and
  block. So the arms make the same table shape, never the same rows.
- **Both write arms write to a tmpfs**, the system temp directory, and delete each run's files.

## The `name` provider draws ten to thirteen times as many names as Mimesis

Mimesis draws 31 to 38 times as many as Faker. Each generator makes 200,000 person names on one
thread. Faker and Mimesis return Python strings in a list. The engine fills an Arrow string column
through `sd.generate`, from a one-column profile whose `semantic.generator_hint.provider` is `name`.
`name_generators.py` builds that profile when it runs.

## A 4-column copula takes 1.6 to 1.9 times as long as drawing its columns alone, and a conditional table at most 1.35

`benchmarks/dependent_columns.py`, which `task bench` runs, adds one column to `eight-columns` and
times `sd.generate` with and without the dependence. Its copula arm adds a normal `discount` and
states Spearman values from 0.2 to 0.9 between it, `amount`, `qty` and `score`. Its conditional arm
adds a three-value `tier`, drawn given each of the 50 categories. It printed:

| Arm | Threads | Work | Per second, range of 5 runs | Output | Load average, before and after |
| --- | --- | --- | --- | --- | --- |
| engine, `sd.generate` | 1 | eight columns and `discount`, independently, 10M rows | 6.99M to 8.4M | — | 3.6 to 3.5 |
| engine, `sd.generate` | 1 | the same, with a 4-column copula, 10M rows | 4.34M to 4.49M | — | 3.5 to 3.2 |
| engine, `sd.generate` | 1 | eight columns and `tier`, independently, 10M rows | 7.8M to 7.9M | — | 3.2 to 3.1 |
| engine, `sd.generate` | 1 | the same, with `tier` given `category`, 10M rows | 6.8M to 6.85M | — | 3.1 to 2.9 |
| engine, `sd.generate` | 16 | eight columns and `discount`, independently, 10M rows | 57.2M to 59.8M | — | 2.9 to 2.9 |
| engine, `sd.generate` | 16 | the same, with a 4-column copula, 10M rows | 32.1M to 33.1M | — | 2.9 to 2.9 |
| engine, `sd.generate` | 16 | eight columns and `tier`, independently, 10M rows | 55M to 56.2M | — | 2.9 to 4.1 |
| engine, `sd.generate` | 16 | the same, with `tier` given `category`, 10M rows | 41.5M to 49.5M | — | 4.1 to 4.1 |
| engine, `sd.generate` | — | Spearman amount x qty over 1M rows, stated 0.9 | 0.9001 | — | — |
| engine, `sd.generate` | — | Spearman amount x score over 1M rows, stated 0.6 | 0.6001 | — | — |
| engine, `sd.generate` | — | Spearman amount x discount over 1M rows, stated 0.4 | 0.4011 | — | — |
| engine, `sd.generate` | — | Spearman qty x score over 1M rows, stated 0.5 | 0.5010 | — | — |
| engine, `sd.generate` | — | Spearman qty x discount over 1M rows, stated 0.3 | 0.3010 | — | — |
| engine, `sd.generate` | — | Spearman score x discount over 1M rows, stated 0.2 | 0.2005 | — | — |

- **Drawing alone takes one uniform per column and row. The copula takes one normal per member**,
  multiplies the four by the 4×4 Cholesky factor, and takes each result's normal CDF. Each column
  then reads that level through its own inverse CDF, as it reads its own uniform.
- **A conditional table draws from the alias table its parent's value picks.** Drawing alone draws
  from the column's own, so the row adds a lookup of the parent's value.
- **The runs shared the machine with other work**, at the load averages each row records.

## A 40-column copula group no valid matrix holds plans in under 3 seconds

`benchmarks/dependent_columns.py` also plans and draws 10 rows of a 40-column group. Each of its
780 pairs is stated at a Spearman value drawn from ±0.8, and half its members tie most rows at one
value. No valid matrix holds such pairs, so each plan repairs the group. It printed:

| Arm | Threads | Work | Per second, range of 5 runs | Output | Load average, before and after |
| --- | --- | --- | --- | --- | --- |
| engine, `sd.generate` | 1 | plan and draw 10 rows of a 40-column copula group, its 780 stated pairs held by no valid matrix | 0.372 to 0.377 | — | 7.6 to 6.7 |

- **The fit's work has a fixed budget, so a larger group takes fewer fitted steps rather than more
  time.** Each system the fit solves counts as the cube of the stated pairs. This group's fit
  stops after one step, in about 0.26 s.
- **The rest of the plan is the projection**, whose eigendecompositions grow as the cube of the
  members.

## Drawing its foreign keys holds a narrow table to a third to a half of its rate alone, and a wide one loses less

`benchmarks/related_tables.py`, which `task bench` runs, generates one table of a bundle three ways
through `sd.generate`. The first arm generates it from its own profile alone. The second generates
it with every table it draws from, parents first, each foreign key drawn by its relationship. The
third copies its inherited columns too. A bundle arm's rate is the table's rows over the whole
run, its parents' generation included.

```bash
uv run benchmarks/related_tables.py                                              # orders-customers' orders at scale 10
uv run benchmarks/related_tables.py --bundle tpch.bundle.yaml --table orders --scale 4
```

The first is the bundled example's 5.5M orders over 400,000 customers. The second is TPC-H's 6M
orders over 600,000 customers, from a bundle `profile create --tables` wrote of its scale factor 1
files. It printed:

| Bundle | Threads | Arm | Per second, range of 5 runs | Load average, before and after |
| --- | --- | --- | --- | --- |
| `orders-customers` | 1 | `orders` alone | 4.39M to 8.26M | 28.2 to 27.8 |
| `orders-customers` | 1 | with `customers`, each foreign key drawn | 1.27M to 2.11M | 27.8 to 26.3 |
| `orders-customers` | 1 | the same, copying 1 inherited column | 1.68M to 2.69M | 26.3 to 23.6 |
| `orders-customers` | 16 | `orders` alone | 19.5M to 50.6M | 23.6 to 23.6 |
| `orders-customers` | 16 | with `customers`, each foreign key drawn | 9.8M to 14.6M | 23.6 to 23.6 |
| `orders-customers` | 16 | the same, copying 1 inherited column | 6.57M to 13.9M | 23.6 to 24.5 |
| TPC-H | 1 | `orders` alone | 1.31M to 1.38M | 18.1 to 15.9 |
| TPC-H | 1 | with `customer` and `nation`, each foreign key drawn | 0.822M to 0.998M | 15.9 to 18.5 |
| TPC-H | 16 | `orders` alone | 6.84M to 8.56M | 18.5 to 18.8 |
| TPC-H | 16 | with `customer` and `nation`, each foreign key drawn | 4.79M to 6.62M | 18.8 to 19.4 |

- **A foreign key walks two keyed permutations per row.** One takes the row to its slot, the other
  takes the slot's rank to a parent row. Under `TABULATED_PARENTS` parents, the rank is a search
  of counts tabulated at plan time.
- **A child copying a parent column with listed values generates that column once at plan
  time.** Each rank's parent is then one lookup in a table of `PLACED_PARENTS` rows at most.
- **TPC-H's `orders` alone generates six to seven times slower than the example's.** So the same
  draw is a smaller share of each row.
- **An inherited column generates the parent blocks its rows touch**, cached per thread, and copies
  each row's value from them.
- **The runs shared the machine at a load average of 15.3 to 28.2**, against 2.9 to 6.5 for the
  sections above. So a range here is wide, and only rows run beside each other compare.

## One of nine columns drawn as text slows a table 4% to 23% on one thread, and 15% to 38% on sixteen

`benchmarks/type_mix_columns.py`, which `task bench` runs, adds an `int64` `user_id` of 25,000
distinct values to `eight-columns`. It times `sd.generate` with the column typed, then with
`type_mix_fractions: {integer: 0.75, string: 0.25}`, which draws it as text. It printed:

| Arm | Threads | Work | Per second, range of 5 runs | Load average, before and after |
| --- | --- | --- | --- | --- |
| engine, `sd.generate` | 1 | eight columns and `user_id`, as `int64`, 10M rows | 6.51M to 7.9M | 6.5 to 6.2 |
| engine, `sd.generate` | 1 | the same, `user_id` drawn as text holding 25% strings, 10M rows | 6.09M to 6.27M | 6.2 to 5.9 |
| engine, `sd.generate` | 16 | eight columns and `user_id`, as `int64`, 10M rows | 48.7M to 54M | 5.9 to 5.9 |
| engine, `sd.generate` | 16 | the same, `user_id` drawn as text holding 25% strings, 10M rows | 33.6M to 41.6M | 5.9 to 5.9 |

- **A text row does three things where a typed row does one.** It draws the same own value, then a
  uniform picks its share, then it writes the value's digits or a string into a string array.
- **A table pays this only on its text columns.** A column whose type mix is all its own type draws
  at the typed rate.

## The dependence passes take a sixth of a Polars profile of the taxi trips, and a fifth of the claims

`profile create` under cProfile gives each pass's share of one profile:

```bash
python -m cProfile -o profile.prof "$(command -v doppeldata)" profile create yellow_tripdata_2024-03.parquet --out taxi.yaml
```

`pstats` reads each function's cumulative time from `profile.prof`. Each share below is of
`profile_table`, which profiles the whole table. A share within one run moves less with the
machine's load than the run's wall time does.

| Source | Rows | Columns | `derived_columns` | `column_dependence` | `draft_plan`, inside it |
| --- | --- | --- | --- | --- | --- |
| New York yellow taxi trips, March 2024, Parquet | 3,582,628 | 19 | 9% | 7% | 1% |
| CMS DE-SynPUF carrier claims 1A, CSV | 2,370,667 | 142 | 5% | 15% | 7% |

- **`derived_columns` screens each candidate lag and expression on a sample**, then confirms each
  one the sample keeps on the rows profiled.
- **`draft_plan` plans the draft twice through the engine.** The first plan names the copula
  groups. The second names what the plan sets aside. Most of the claims' share is one 37-member
  copula group whose stated pairs no valid matrix holds, so each plan repairs it.
- **The runs shared the machine at a load average of 34 to 42 on 16 threads**, so their wall
  times are left out.

## A Polars profile of the claims peaks at 0.8 to 1.1 GB up to four times the file

`/usr/bin/time -f '%e %M'` over `doppeldata profile create --policy healthcare`, on the first rows
of the CMS DE-SynPUF carrier claims 1A CSV, 142 columns, on Polars 2.0.0 and DuckDB 2.0.0. The last
two rows repeat the file's rows. The runs shared the machine at a load average of 14 to 34 on 16
threads, so each wall time is an upper bound. A range is two runs.

| Rows | CSV size | Peak memory | Wall time |
| --- | --- | --- | --- |
| 200,000 | 100 MB | 998 MB | 34.2 s |
| 600,000 | 299 MB | 891 MB | 57.5 s |
| 2,370,667 | 1.2 GB | 801 to 883 MB | 134 to 152 s |
| 4,741,334, the file twice | 2.4 GB | 922 to 953 MB | 233 to 234 s |
| 9,482,668, the file four times | 4.7 GB | 1,081 MB | 554 s |

A traced figure below samples `/proc/self/statm` every 10 ms around each `PolarsBackend` method.
Decay off is `_RJEM_MALLOC_CONF=dirty_decay_ms:0,muzzy_decay_ms:0`. These figures hold for the
claims' short cells. The next section measures long text.

- **Holding the table in memory peaked at 2,018 MB and 4,003 MB on the first two rows.** It held
  about 5 KB a row, as 142 text columns of Polars string views. It ran in 32.6 s and 45.2 s, so the
  stage and the batches take 5% longer at 200,000 rows and 27% longer at 600,000.
- **The peak grows by about 35 bytes a row past the full file, a constant plus about one column.**
  `distinct_rows`' hash and the count over it hold 17 bytes a row. At four times the file a batch
  reads one column, which an exact quantile or distinct count holds.
- **No one pass sets the peak.** Traced, `distinct_rows` is highest on the full file at 878 MB, and
  `cross_counts` and `grouped_rates` on twice the file at 993 MB.
- **Wall time follows the rows.** The same traces spent 574 s and 1,155 s of CPU, whose ratio load
  moves little. On the same file, load alone moved a traced wall from 217 s to 462 s.
- **Parsing every row before drawing a sample grew the peak through what the allocator kept.** The
  sample's own rows hold 29 MB. Its pass still peaked at 924 to 971 MB on the full file and 1,236 to
  1,381 MB on twice the file. With jemalloc's decay turned off, those read 443 to 471 MB and 501 to
  521 MB. So `sample` draws its rows first, which takes that pass from 28 s of CPU to 5 s.
- **`rank_correlations` over a 20,000-row sample adds about 950 MB if it holds every pair at once.**
  So it cuts its pairs by the value budget.

## Weighing text by its bytes takes 20 columns of 1 KB text from 3.2 to 3.7 GB down to 1.9 to 2.8 GB

`/usr/bin/time -l` over `doppeldata profile create`, on CSVs of 20 columns whose cells each hold
1,000 random base64 characters. The machine was an Apple M5 Pro with 24 GB under macOS 27.3, on
Polars 2.0.0 and DuckDB 2.0.0. Unweighed means each column weighs 1 and `sample` holds its parts in
Polars. A range is two runs.

| Rows | CSV size | Peak unweighed | Peak weighed | Wall unweighed | Wall weighed |
| --- | --- | --- | --- | --- | --- |
| 50,000 | 1.0 GB | 3,317 to 3,748 MB | 2,152 to 2,828 MB | 15.4 to 16.9 s | 14.8 to 15.6 s |
| 100,000 | 2.0 GB | 3,242 to 3,630 MB | 1,873 to 2,511 MB | 22.8 to 44.0 s | 17.5 to 21.1 s |

A traced figure below records how far each `PolarsBackend` method raised `ru_maxrss`.

- **The copy to the stage peaks at about 1.4 GB on both files.** `read` raised the peak by 1,360 to
  1,365 MB. Its copy holds row groups of 20,480 rows of 20 KB each.
- **Unweighed, one batch reads all 20 columns.** `aggregate` then added 1.5 to 1.6 GB. Weighed, a
  batch reads five columns at 50,000 rows and two at 100,000, and `aggregate` adds 0.5 to 0.9 GB.
- **A 20,000-row sample peaked at 3,767 MB on the 2 GB file with its parts held in Polars.** With
  its parts held as Arrow, it peaked at 2,727 MB reading eight columns a pass, and at 2,165 MB
  reading one. Its rows hold 403 MB.
- **Measuring the weights takes 0.6 s on the 2 GB file.** One column at a time held 270 MB over the
  copy's peak. All 20 at once held 1.2 GB.
- **Each profile matched its unweighed run byte for byte**, but for the time it was generated.

## `ROW_BY_ROW_COLUMNS` of 8 saves about 240 MB against 16, and the other two constants sit where moving them saves little

Each row profiles the whole claims file under `--policy healthcare` with no tracer, on a shared
machine at a load average of 12 to 28. A range is two or three runs, so it shows that load's reach.

| `BATCH_VALUES` | `ROW_BY_ROW_COLUMNS` | `STAGE_ROW_GROUP_ROWS` | Peak memory | Wall time |
| --- | --- | --- | --- | --- |
| 16M | 8 | 20,480 | 849 to 925 MB | 117 to 137 s |
| 16M | 8 | 8,192 | 860 to 861 MB | 117 to 126 s |
| 16M | 16 | 20,480 | 1,079 to 1,156 MB | 103 to 131 s |
| 16M | 16 | 8,192 | 933 MB | 108 s |
| 16M | 32 | 20,480 | 1,364 MB | 127 s |
| 32M | 16 | 20,480 | 1,295 MB | 109 s |
| 8M | 16 | 20,480 | 1,146 MB | 114 s |

- **Walls overlap across the 8 and 16 column rows**, so 8's saving comes at no cost load lets this
  table see.
- **`BATCH_VALUES` of 16M reads 6 of the claims' columns at a time.** At 16 columns, 32M adds about
  170 MB and 8M saves nothing, because the row by row passes set that peak.
- **`STAGE_ROW_GROUP_ROWS` of 20,480 writes 120 MB for the file.** At 8 columns, a row group of 8,192
  rows saves about 20 MB of peak and writes 132 MB.

The copy to the stage is its own peak. Each row runs `COPY` alone in a fresh process, on 600,000
rows, with ZSTD level 1, on the same shared machine:

| Threads | Other setting | Peak memory | Wall time |
| --- | --- | --- | --- |
| 16 | row groups of 122,880 rows | 3,489 MB | 7.8 s |
| 4 | row groups of 122,880 rows | 2,099 MB | 6.1 s |
| 2 | row groups of 122,880 rows | 1,494 MB | 5.3 s |
| 16 | `memory_limit` 1 GB | 875 MB | 19.4 s |
| 16 | `memory_limit` 500 MB | 631 MB | 83.2 s |
| 4 | `memory_limit` 256 MB | failed, out of memory | 28.5 s |
| 1 | row groups of 122,880 rows | 807 MB | 12.4 s |
| 1 | row groups of 20,480 rows | 353 MB | 10.3 s |

- **One thread with small row groups beats each memory limit on peak and on time**, and sets no
  limit a wide table could reach.
- **On the whole file, one thread's peak is 656 to 738 MB, and
  `allocator_bulk_deallocation_flush_threshold` of 16 MB holds it to 395 MB.** DuckDB accounts for
  only 130 to 170 MB of the first, so the rest is what its allocator retains.

## Snappy writes no faster than ZSTD level 1, and a partition key of 50 values holds a write to one thread

Each row is the writers' own example writing into memory, which keeps nothing:

```bash
cargo run --release -p doppeldata-writers --example write_dataset -- eight-columns --rows 10000000 --file-rows 1000000 --out memory://
```

The rate is the manifest's `elapsed_ms`, and peak memory is GNU time's maximum resident set. The load
average ran from 4.2 to 5.7.

| Flags added | Rows/s | Written | Peak memory |
| --- | --- | --- | --- |
| `--threads 16` | 17.7M to 19.7M | 337.8 MB | 619 to 864 MB |
| `--threads 1` | 3.15M to 3.30M | 337.8 MB | 436 to 443 MB |
| `--threads 16 --writer '{"compression":"snappy"}'` | 17.3M to 19.4M | 424.3 MB | 887 MB to 1.11 GB |
| `--threads 16 --partition-by category` | 1.39M to 1.67M | 362.4 MB in 50 files | 1.17 to 1.18 GB |

- **Snappy writes 26% more bytes at the same rate.** So ZSTD level 1 is the better default.
- **A partitioned range holds `file_rows` times the key's 50 values**, so the whole run is one range
  on one worker. It then writes at about half one unpartitioned thread's rate, into 50 open objects.
- **The CLI writes at the writers' own rate.** `data generate` to a tmpfs and this example into
  memory overlap at one thread and at 16, so the CLI and the SDK under it add nothing measurable.

## On Glue 5.1, nine executors write 1B rows in 64 s through `sd.spark.write`, and in 97 s through Spark's writer

One run of each mode, each its own run of the Glue job below:

| Mode | Timed work | Seconds | Rows/s | Per executor | Written | Run billed | DPU-hours |
| --- | --- | --- | --- | --- | --- | --- | --- |
| direct | `sd.spark.write` | 63.7 | 15.70M | 1.74M | 33.76 GB in 1,000 files | 256 s | 0.711 |
| spark | `sd.spark.generate`, then `frame.write.parquet` | 96.5 | 10.36M | 1.15M | 41.20 GB in 954 files | 173 s | 0.482 |

- **Writing directly is 1.5 times as fast.** Spark's files also hold 22% more bytes. Its Parquet
  writer defaults to Snappy, and doppeldata's to ZSTD level 1.
- **Spark mode ran 954 tasks, one per chunk of `CHUNK_BLOCKS` engine blocks.** Spark wrote one
  file per task.
- **Each executor core wrote about 436k rows/s**, against 3.2M on one local thread. The run did not
  split a task's time between generating, encoding, uploading and Spark's own overhead, so the gap
  is not attributed.
- **A billed run is longer than its timed work.** It also holds start-up, installing the wheel, and
  the job's diagnostic tasks before and after the timed call. How those split was not measured.
- **A DPU-hour's price depends on the region**, and is on <https://aws.amazon.com/glue/pricing/>.

The job and how it was timed:

- **Glue 5.1, a `glueetl` job in Python 3**: Spark 3.5.6-amzn-1, Python 3.11.15, pyarrow 22.0.0, and
  the pandas Glue installs.
- **Ten G.1X workers**: one driver, and nine executors of 4 cores and 10g each. Dynamic allocation
  is off. The execution class is STANDARD, with a 60-minute timeout and no retries.
- **`--additional-python-modules` names the library's cp311-abi3 manylinux2014 x86_64 wheel on
  S3**, and nothing else. It was an unstamped build, which reports version 0.0.0.
- **The population is the bundled `eight-columns` profile, 1B rows, seed 42, 1M rows a file**,
  written to a bucket in the job's region.
- **The job times each mode's call on the driver with `time.monotonic`.** Rows/s divides 1B by that
  time, and per executor divides it by the nine executors registered after the call. The direct
  manifest's `elapsed_ms` is 63,606, which agrees.
- **Before and after the timed call, the job ran one diagnostic task per executor core.** Each
  resolved boto3's credentials and imported one chunk, which
  [generating-inside-spark.md](generating-inside-spark.md) reports.

The timed part of the job, with `mode` and `out` its job arguments:

```python
spark = SparkSession.builder.getOrCreate()
profile = sd.Profile.example('eight-columns')
started = time.monotonic()
if mode == 'direct':
    manifest = sd.spark.write(spark, profile, out, rows=10**9, seed=42, file_rows=1_000_000)
else:
    sd.spark.generate(spark, profile, rows=10**9, seed=42).write.mode('errorifexists').parquet(out)
seconds = time.monotonic() - started
```

- **Billed time and DPU-hours are the job run's `ExecutionTime` and `DPUSeconds`**, as Glue reports
  them.
