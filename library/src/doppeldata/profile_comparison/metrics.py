"""The metrics a check and a diff measure, as data: each one's name, summary, bound, default threshold and measurement.

A metric is a function from two profiles to values, each for one column or for the table. A metric
added to `METRICS` reaches the reports, `--thresholds` and the CLI's help with no other change.
"""

import dataclasses as dc
import enum
import itertools
import math
import statistics
from collections.abc import Callable
from collections.abc import Iterable
from collections.abc import Iterator
from collections.abc import Mapping
from typing import Any
from typing import NamedTuple

from doppeldata import _core
from doppeldata.privacy_policy import applied_k_min
from doppeldata.profile_format import LISTING_SECTIONS
from doppeldata.profile_format import TEMPORAL_RATE_SETS
from doppeldata.profile_format import UngenerableProfile
from doppeldata.profile_format import described_rows
from doppeldata.profile_format import engine_plan
from doppeldata.profile_format import listed_section
from doppeldata.profile_format import quantile_level
from doppeldata.profile_format import recoded_values

Document = dict[str, Any]
Column = dict[str, Any]
Shares = tuple[float, float]


class Bound(enum.Enum):
    AT_MOST = 'at_most'
    AT_LEAST = 'at_least'

    def holds(self, value: float, threshold: float) -> bool:
        return value <= threshold if self is Bound.AT_MOST else value >= threshold

    def past(self, value: float, threshold: float) -> float:
        """How far `value` lies past `threshold`, more than zero where it fails."""
        return value - threshold if self is Bound.AT_MOST else threshold - value

    def held_to(self, threshold: float, compared: 'Compared') -> float:
        """The threshold `compared` is judged at: `threshold` moved toward passing by its `credit`, and an upper bound
        held no finer than its `least_threshold`."""
        if self is Bound.AT_MOST:
            return max(threshold + compared.credit, compared.least_threshold)
        return threshold - compared.credit


class Compared(NamedTuple):
    """One column's value, and the statistic it compares where it compares one: the source profile's and the other's.

    `credit` is how far the source's own profile already lies past any threshold, as trimmed extremes leave values
    beyond them. `least_threshold` is the finest threshold the value can be held to, as a distinct count is whole.
    """

    value: float
    expected: float | None = None
    observed: float | None = None
    credit: float = 0.0
    least_threshold: float = 0.0


class Unmeasured(NamedTuple):
    """Why a metric has no value where the source profile states what it compares: the other profile cannot supply it."""

    reason: str
    expected: float | None = None


@dc.dataclass(frozen=True)
class Measurement:
    """One metric's outcome for one column, or for the table where `column` is None. A metric of a pair names its
    second column in `paired_with`, and one of a column given another the value it is worst within in `given_value`.
    Of the outcomes sharing a `group`, a report keeps the one `furthest_past_in_each_group` gives."""

    column: str | None
    compared: Compared | Unmeasured
    paired_with: str | None = None
    given_value: str | None = None
    group: int | None = None


def furthest_past_in_each_group(
    bound: Bound, measurements: Iterable[Measurement], threshold: Callable[[Measurement], float]
) -> list[Measurement]:
    """Each measurement in no group, and of each group the one furthest past the threshold `Bound.held_to` holds it to
    from `threshold`, an unmeasured one furthest, in the order each first appears."""

    def past(measurement: Measurement) -> float:
        if isinstance(measurement.compared, Unmeasured):
            return math.inf
        return bound.past(measurement.compared.value, bound.held_to(threshold(measurement), measurement.compared))

    kept: dict[tuple[str, int], Measurement] = {}
    for at, measurement in enumerate(measurements):
        key = ('alone', at) if measurement.group is None else ('group', measurement.group)
        held = kept.get(key)
        if held is None or past(measurement) > past(held):
            kept[key] = measurement
    return list(kept.values())


@dc.dataclass(frozen=True)
class Thresholded:
    """What a report row is judged by: the name `--thresholds` keys it by, its summary, its bound and its default
    threshold, and whether it measures a pair of columns, whose threshold a thresholds file sets under `defaults`
    alone."""

    name: str
    summary: str
    bound: Bound
    threshold: float
    pairs: bool = dc.field(default=False, kw_only=True)

    def passes(self, value: float, threshold: float) -> bool:
        return self.bound.holds(value, threshold)


@dc.dataclass(frozen=True)
class Metric(Thresholded):
    measure: Callable[[Document, Document], Iterator[Measurement]]


def shared_columns(source: Document, observed: Document) -> Iterator[tuple[Column, Column]]:
    """Each top-level column both profiles hold, in the source profile's order, beside the other profile's."""
    theirs = {column['name']: column for column in observed.get('columns') or []}
    for column in source.get('columns') or []:
        if column['name'] in theirs:
            yield column, theirs[column['name']]


def per_column(
    measure_column: Callable[[Column, Column], Compared | Unmeasured | None],
) -> Callable[[Document, Document], Iterator[Measurement]]:
    """A table metric measuring each top-level column both profiles hold, in the source profile's order.

    `measure_column` returns None where the source states nothing the metric compares, so the metric does not apply.
    """

    def measure(source: Document, observed: Document) -> Iterator[Measurement]:
        for ours, theirs in shared_columns(source, observed):
            compared = measure_column(ours, theirs)
            if compared is not None:
                yield Measurement(ours['name'], compared)

    return measure


def described_values(document: Document, column: Column) -> float:
    """The values not null a profile's rates for `column` are shares of, or 0 where it states no row count."""
    rows = described_rows(document) or 0
    return rows * (1 - (column.get('null_fraction') or 0.0))


@dc.dataclass(frozen=True)
class Stated:
    """What a profile states about its CDF at `value`: the least and greatest share below it, and through it."""

    value: float
    below: Shares
    through: Shares


def stated_points(numeric: dict[str, Any]) -> list[Stated]:
    """Every point a numeric block states its CDF at: each quantile, each histogram edge its counts pin, and zero.

    A p-quantile q states only that the share below q is at most p and the share through q at least p, so a value
    several quantiles share is a jump they all sit on. Every rate is a share of the non-null values, as the counts are.
    """
    quantiles = {quantile_level(name): value for name, value in (numeric.get('quantiles') or {}).items()}
    points = [Stated(value, (0.0, level), (level, 1.0)) for level, value in quantiles.items()]
    histogram = numeric.get('histogram') or {}
    edges, counts, overflow = histogram.get('edges') or [], histogram.get('bin_rows') or [], histogram.get('overflow')
    below, above = (overflow['rows_below'], overflow['rows_above']) if overflow else (0, 0)
    total = below + sum(counts) + above
    if total and len(edges) == len(counts) + 1:
        cumulative = [share / total for share in itertools.accumulate(counts, initial=below)]
        # Without overflow, the outer bins hold the rows beyond the trimmed extremes, so the outer edges pin nothing.
        pinned = range(len(edges) - 1) if overflow else range(1, len(edges) - 1)
        points += [Stated(edges[at], (cumulative[at], cumulative[at]), (cumulative[at], 1.0)) for at in pinned]
        if overflow:
            # The last bin holds its upper edge, so its count reaches through that edge rather than below it.
            points.append(Stated(edges[-1], (0.0, cumulative[-1]), (cumulative[-1], cumulative[-1])))
    negative, zero = numeric.get('negative_fraction'), numeric.get('zero_fraction')
    if negative is not None and zero is not None:
        points.append(Stated(0.0, (negative, negative), (negative + zero, negative + zero)))
    return points


def allowed(points: list[Stated], x: float) -> tuple[Shares, Shares]:
    """The least and greatest share below `x`, and through `x`, of any CDF holding every stated point."""
    below = (
        max([p.through[0] for p in points if p.value < x] + [p.below[0] for p in points if p.value == x], default=0.0),
        min([p.below[1] for p in points if p.value >= x], default=1.0),
    )
    through = (
        max([p.through[0] for p in points if p.value <= x], default=0.0),
        min([p.below[1] for p in points if p.value > x] + [p.through[1] for p in points if p.value == x], default=1.0),
    )
    return below, through


def apart(a: Shares, b: Shares) -> float:
    """How far apart two ranges of share are, zero where they overlap."""
    return max(0.0, b[0] - a[1], a[0] - b[1])


def kolmogorov_smirnov(source: Column, observed: Column) -> Compared | Unmeasured | None:
    """The largest gap between two numeric columns' CDFs that their profiles force, at the points the source states.

    At each point, each side's share below it and through it is the range its own stated points allow, with nothing
    interpolated between them. So the value is a lower bound on the KS distance between the two datasets.
    """
    a, b = source.get('numeric'), observed.get('numeric')
    # A sequence draws nothing, so it holds its start and step at any row count rather than a distribution.
    if not a or a.get('sequence'):
        return None
    mine, theirs = stated_points(a), stated_points(b or {})
    if not mine:
        return None
    if not theirs:
        return Unmeasured('the other profile states no quantile, histogram edge or zero share for the column')
    gaps = []
    for x in {point.value for point in mine}:
        (below_mine, through_mine), (below_theirs, through_theirs) = allowed(mine, x), allowed(theirs, x)
        gaps += [apart(below_mine, below_theirs), apart(through_mine, through_theirs)]
    return Compared(max(gaps))


def category_shares(column: Column) -> dict[Any, float] | None:
    """A column's share of values in each listed category: a string or numeric column's top values, or a boolean's two.

    A column counted against a frozen list where every value fell under k_min lists none, and has no share in any.
    """
    listing = listed_section(column)
    if listing:
        return {entry['value']: entry['fraction'] for entry in listing[1]['top_values']}
    if any('overflow' in (column.get(section) or {}) for section in LISTING_SECTIONS):
        return {}
    boolean = column.get('boolean') or {}
    if boolean.get('true_fraction') is not None:
        return {'true': boolean['true_fraction'], 'false': 1 - boolean['true_fraction']}
    return None


def share_distance(p: Mapping[Any, float], q: Mapping[Any, float], *, folded: float = 0.0) -> float:
    """Half the summed difference in share, over `p`'s categories and every other value as one more.

    A category `q` leaves out may hold up to `folded` of its values inside its other share, as a value under k_min rows
    folds into `other`, and is taken to hold as much of its share in `p` as that allows.
    """
    listed = {category: q.get(category, 0.0) for category in p}
    room = max(0.0, 1 - sum(q.values()))
    for category in p:
        if category not in q:
            listed[category] = min(p[category], folded, room)
            room -= listed[category]
    other_p, other_q = max(0.0, 1 - sum(p.values())), max(0.0, 1 - sum(listed.values()))
    return (sum(abs(p[category] - listed[category]) for category in p) + abs(other_p - other_q)) / 2


def beyond_sampling(distance: float, shares: Mapping[Any, float], inverse_values: float) -> float:
    """`distance` less the share distance two samples of `shares` are expected to lie apart, and never below 0.

    `inverse_values` is the sum of one over each sample's values. A category's expected gap is the normal
    approximation's, `sqrt(2/π · p(1 − p) · inverse_values)`, and never more than `2p`, which bounds it where few rows hold the category.
    """
    every = [*shares.values(), max(0.0, 1 - sum(shares.values()))]
    expected = sum(min(math.sqrt(2 / math.pi * share * (1 - share) * inverse_values), 2 * share) for share in every) / 2
    return max(0.0, distance - expected)


def total_variation(source: Document, observed: Document) -> Iterator[Measurement]:
    """For each column, the share distance over a categorical column's values, or the largest over a date or
    timestamp's month, weekday and hour, beyond what sampling alone puts between two profiles of one distribution.
    """
    k_min = applied_k_min(observed.get('privacy') or {})
    for ours, theirs in shared_columns(source, observed):
        counts = described_values(source, ours), described_values(observed, theirs)
        inverse_values = sum(1 / count for count in counts if count)
        folded = (k_min - 1) / counts[1] if counts[1] else 0.0
        compared = column_variation(ours, theirs, inverse_values, folded)
        if compared is not None:
            yield Measurement(ours['name'], compared)


def column_variation(source: Column, observed: Column, inverse_values: float, folded: float) -> Compared | Unmeasured | None:
    a, b = source.get('temporal') or {}, observed.get('temporal') or {}
    if any(a.get(shares) for shares in TEMPORAL_RATE_SETS):
        distances = []
        for shares in TEMPORAL_RATE_SETS:
            if a.get(shares) and b.get(shares):
                stated = dict(enumerate(a[shares]))
                distances.append(beyond_sampling(share_distance(stated, dict(enumerate(b[shares]))), stated, inverse_values))
        return Compared(max(distances)) if distances else Unmeasured('the other profile holds none of the month, weekday or hour shares')
    p, q = category_shares(source), category_shares(observed)
    if p is None:
        return None
    if q is None:
        return Unmeasured('the other profile lists no top values or true rate for the column')
    return Compared(beyond_sampling(share_distance(p, q, folded=folded), p, inverse_values))


def null_rate_changes(source: Document, observed: Document) -> Iterator[Measurement]:
    """For each column, how far its null rate moved beyond what sampling alone puts between two profiles of one rate."""
    inverse_rows = sum(1 / rows for rows in (described_rows(source), described_rows(observed)) if rows)
    for ours, theirs in shared_columns(source, observed):
        compared = null_rate_change(ours, theirs, inverse_rows)
        if compared is not None:
            yield Measurement(ours['name'], compared)


def null_rate_change(source: Column, observed: Column, inverse_rows: float) -> Compared | Unmeasured | None:
    a, b = source.get('null_fraction'), observed.get('null_fraction')
    return rate_beyond_sampling(a, b, 'the other profile holds no null rate for the column', inverse_rows)


def zero_rate_changes(source: Document, observed: Document) -> Iterator[Measurement]:
    """For each column, how far its share of zeros moved beyond what sampling alone puts between two profiles of one rate."""
    for ours, theirs in shared_columns(source, observed):
        counts = described_values(source, ours), described_values(observed, theirs)
        compared = zero_rate_change(ours, theirs, sum(1 / count for count in counts if count))
        if compared is not None:
            yield Measurement(ours['name'], compared)


def zero_rate_change(source: Column, observed: Column, inverse_values: float) -> Compared | Unmeasured | None:
    a, b = ((column.get('numeric') or {}).get('zero_fraction') for column in (source, observed))
    missing = 'the other profile holds no zero rate for the column, which it writes from k_min values'
    return rate_beyond_sampling(a, b, missing, inverse_values)


def rate_beyond_sampling(a: float | None, b: float | None, missing: str, inverse_counts: float) -> Compared | Unmeasured | None:
    """The change from rate `a` to `b` less the gap sampling puts between two profiles of `a`, as `tvd` measures a column
    of two values. `inverse_counts` sums one over the count each rate is a share of, and a profile stating no row count
    adds no term, because its rate is the parameter itself.
    """
    compared = rate_change(a, b, missing)
    if not isinstance(compared, Compared) or a is None:
        return compared
    return compared._replace(value=beyond_sampling(compared.value, {'rate': a}, inverse_counts))


def rate_change(a: float | None, b: float | None, missing: str) -> Compared | Unmeasured | None:
    """The absolute difference of two rates, Unmeasured with `missing` where only the source holds one."""
    if a is None:
        return None
    if b is None:
        return Unmeasured(missing, a)
    return Compared(abs(b - a), a, b)


def distinct_ratio_change(source: Column, observed: Column) -> Compared | Unmeasured | None:
    """How far the observed distinct ratio falls outside the range `distinct_ratio_range` allows, relative to its nearer end.

    At the source's own row count the range is the source's ratio, so the value is the relative change in ratio. A distinct
    count is whole, so the threshold is held no finer than one and a half values of the end's count. Half a value is
    because that count need not be whole, and one value is a miss no draw over a few rows can rule out. A source with no
    values has no ratio to measure against.

    The expected ratio is the one the value is measured against: the observed ratio where the range holds it, else the
    nearer end. So expected and observed differ exactly where the value is above 0.
    """
    ours, theirs = ((column.get('distinct') or {}) for column in (source, observed))
    a, b = ours.get('ratio'), theirs.get('ratio')
    if not a:
        return None
    if b is None:
        return Unmeasured('the other profile counts no distinct values for the column, because it holds none', a)
    if not ours.get('approx_values') or not theirs.get('approx_values'):
        return Compared(abs(b - a) / a, a, b)
    rows = theirs['approx_values'] / b
    low, high = distinct_ratio_range(ours['approx_values'], a, rows)
    end = low if b < low else high
    outside = (low - b) / low if b < low else (b - high) / high if b > high else 0.0
    return Compared(outside, min(max(b, low), high), b, least_threshold=1.5 / (end * rows))


def drawn_distinct(document: Document) -> Document:
    """`document` with each recoded column's distinct count stated as the values its generator draws.

    The privacy floor rewrites a remainder of fewer than k_min rows as the modal value, so data generated from the list
    holds only the values it lists, and no other share. A diff of two profiles of data reads each at its own count.
    """
    columns = []
    for column in document.get('columns') or []:
        listing = listed_section(column)
        if listing and recoded_values(column):
            distinct = column['distinct']
            listed = len(listing[1]['top_values'])
            column = column | {
                'distinct': distinct | {'approx_values': listed, 'ratio': distinct['ratio'] * listed / distinct['approx_values']}
            }
        columns.append(column)
    return document | {'columns': columns}


def distinct_ratio_range(count: int, ratio: float, rows: float) -> tuple[float, float]:
    """The distinct ratios `rows` rows may hold of a source whose `count` distinct values are `ratio` of its rows.

    One profile cannot show whether a column keeps its ratio at another size or keeps its count, so the range holds both.
    One end is the ratio held. Above the source's rows the other is `count` saturated. Below them it is what a random
    sample of the source holds where each value fills an equal share of its rows: `count · (1 − (1 − rows/N)^(N/count))`.
    """
    source_rows = count / ratio
    if rows >= source_rows:
        return count / rows, ratio
    sampled = count * (1 - (1 - rows / source_rows) ** (source_rows / count))
    return ratio, sampled / rows


def boundary_adherences(source: Document, observed: Document) -> Iterator[Measurement]:
    """For each column, the share of observed values inside the source's outer histogram edges, credited with the share
    of the source's own values its extremes leave beyond them."""
    k_min = applied_k_min(source.get('privacy') or {})
    for ours, theirs in shared_columns(source, observed):
        compared = boundary_adherence(ours, theirs, beyond_extremes_share(ours, described_values(source, ours), k_min))
        if compared is not None:
            yield Measurement(ours['name'], compared)


def beyond_extremes_share(column: Column, values: float, k_min: int) -> float:
    """The share of a source column's `values` its extremes' method leaves beyond them, on both sides together.

    Trimmed extremes sit at rank k_min from each end, so up to k_min − 1 values lie beyond each by construction, and
    exact extremes leave none. A profile stating no row count leaves no share.
    """
    method = ((column.get('numeric') or {}).get('extremes') or {}).get('method')
    beyond_each = _core.rows_beyond_each_extreme(method, k_min) if method else None
    return min(1.0, 2 * beyond_each / values) if beyond_each and values else 0.0


def boundary_adherence(source: Column, observed: Column, credited: float) -> Compared | Unmeasured | None:
    """The share of observed values inside the source's outer histogram edges, from the rows counted outside them. Its
    credit is `credited`, the share the source's own values can lie outside them.

    The outer edges are the source's trimmed extremes, or half a unit beyond them in an integral column. Only a
    histogram counted against the source's edges carries `overflow`, so a profile binned afresh is Unmeasured.
    """
    numeric = source.get('numeric') or {}
    edges, counted = numeric.get('histogram'), (observed.get('numeric') or {}).get('histogram')
    if not edges or numeric.get('sequence'):
        return None
    if not counted or 'overflow' not in counted or (counted['edges'][0], counted['edges'][-1]) != (edges['edges'][0], edges['edges'][-1]):
        return Unmeasured("the other profile was not counted against the source's histogram edges")
    outside = counted['overflow']['rows_below'] + counted['overflow']['rows_above']
    total = outside + sum(counted['bin_rows'])
    if not total:
        return Unmeasured('the other profile counts no values for the column')
    return Compared(1 - outside / total, credit=credited)


def relative_change(expected: float, observed: float | None, missing: str) -> Compared | Unmeasured:
    if observed is None:
        return Unmeasured(missing, expected)
    return Compared(abs(observed - expected) / expected, expected, observed)


NO_LAYOUT = 'the other profile records no file layout, as a profile of a table in memory does'


def layouts(source: Document, observed: Document) -> tuple[dict[str, Any], dict[str, Any]]:
    """Each profile's `source.layout`, empty where it records none."""
    ours, theirs = (((document.get('source') or {}).get('layout') or {}) for document in (source, observed))
    return ours, theirs


def expected_files(source: Document, observed: Document) -> float:
    """The files the source's layout gives the rows checked: its count scaled to them, and at least one file for each
    combination of the partition keys' values those rows can fill.
    """
    ours, _ = layouts(source, observed)
    source_rows, rows = ((document.get('dataset') or {}).get('rows') for document in (source, observed))
    scale = rows / source_rows if source_rows and rows is not None else 1.0
    combinations = math.prod(key.get('values') or 1 for key in partition_keys(ours))
    count = ours.get('files') or 1
    return max(1.0, count * scale, min(combinations, rows) if rows is not None else combinations)


def partition_keys(layout: dict[str, Any]) -> list[dict[str, Any]]:
    keys: list[dict[str, Any]] = (layout.get('partitioning') or {}).get('keys') or []
    return keys


def file_count_change(source: Document, observed: Document) -> Iterator[Measurement]:
    """The file count's change, relative to the count `expected_files` gives."""
    ours, theirs = layouts(source, observed)
    if not ours.get('files'):
        return
    if not theirs:
        yield Measurement(None, Unmeasured(NO_LAYOUT))
        return
    expected = expected_files(source, observed)
    yield Measurement(None, relative_change(expected, theirs.get('files'), 'the other profile counts no files'))


def rows_per_file_change(source: Document, observed: Document) -> Iterator[Measurement]:
    """The median rows per file's change, relative to the source's, or to the rows checked over the files expected where
    that is fewer.
    """
    ours, theirs = layouts(source, observed)
    median = (ours.get('rows_per_file') or {}).get('p50')
    if not median:
        return
    if not theirs:
        yield Measurement(None, Unmeasured(NO_LAYOUT))
        return
    rows = (observed.get('dataset') or {}).get('rows')
    expected = min(median, rows / expected_files(source, observed)) if rows else median
    held = (theirs.get('rows_per_file') or {}).get('p50')
    yield Measurement(None, relative_change(expected, held, 'the other profile counts no rows per file'))


def partition_share_change(source: Document, observed: Document) -> Iterator[Measurement]:
    """For each Hive key the source lists value shares of, the largest change in one value's share of rows, relative to it."""
    ours, theirs = layouts(source, observed)
    keyed = [key for key in partition_keys(ours) if key.get('value_fractions')]
    if keyed and not theirs:
        yield Measurement(None, Unmeasured(NO_LAYOUT))
        return
    keys = {key['name']: key for key in partition_keys(theirs)}
    for key in keyed:
        shares = key['value_fractions']
        held = (keys.get(key['name']) or {}).get('value_fractions')
        if held is None:
            yield Measurement(key['name'], Unmeasured(f"the other profile's files hold no shares of {key['name']}'s values"))
            continue
        changes = [
            Compared(abs(held.get(value, 0.0) - share) / share, share, held.get(value, 0.0)) for value, share in shares.items() if share
        ]
        if changes:
            yield Measurement(key['name'], max(changes, key=lambda compared: compared.value))


def malformed_shares(document: Document) -> dict[str, float] | None:
    """Each reason a CSV reader rejected rows for, by its share of the rows read, or None for a profile of no CSV or TSV."""
    csv = (document.get('source') or {}).get('csv')
    return None if csv is None else dict((csv.get('malformed') or {}).get('type_fractions') or {})


def malformed_rate_change(source: Document, observed: Document) -> Iterator[Measurement]:
    """The largest change in the share of rows a CSV reader rejects, or in one reason's share, relative to the source's
    malformed rate.

    Dividing by the whole rate rather than a reason's own share keeps a reason that rejects a handful of rows from
    deciding the row on sampling noise.
    """
    shares = {reason: share for reason, share in (malformed_shares(source) or {}).items() if share}
    if not shares:
        return
    held = malformed_shares(observed)
    if held is None:
        yield Measurement(None, Unmeasured('the other profile records no malformed rows, because it is not of CSV or TSV'))
        return
    whole, held_whole = sum(shares.values()), sum(held.values())
    changes = [
        Compared(abs(held_whole - whole) / whole, whole, held_whole),
        *(Compared(abs(held.get(reason, 0.0) - share) / whole, share, held.get(reason, 0.0)) for reason, share in shares.items()),
    ]
    yield Measurement(None, max(changes, key=lambda compared: compared.value))


def source_plan(source: Document) -> '_core.Plan | Unmeasured':
    """The engine's plan of the source, or why it refuses to plan it, as a diff of two profiles may hold a source it
    refuses."""
    try:
        return engine_plan(source, 'the source profile')
    except UngenerableProfile as refused:
        issue = refused.issues[0]
        return Unmeasured(f'the engine cannot plan the source profile: {issue.message} at {issue.field or "/"} [{issue.code}]')


CORRELATION_THRESHOLD = 0.05
# A copula group's pairs are judged together, so each is held at the Bonferroni bound for this family-wise level over
# them, and never finer than this many standard errors.
CORRELATION_FAMILY_LEVEL = 0.05
CORRELATION_STANDARD_ERRORS = 3.0


def correlation_changes(source: Document, observed: Document) -> Iterator[Measurement]:
    """For each Gaussian copula the source plans, the change in each Spearman correlation it states between two of the
    copula's columns, grouped by the copula, so a report names the pair furthest past what it is held to. A pair the
    other profile states no correlation for lies furthest.

    A pair's least threshold is as many standard errors of the change as `correlation_standard_errors` gives the group,
    where both profiles state the rows they measured it on and the other the influence of a row on it. Two samples of
    the same data move a pair by about one standard error."""
    stated = spearman_entries(source)
    if not stated:
        return
    planned = source_plan(source)
    if isinstance(planned, Unmeasured):
        yield Measurement(None, planned)
        return
    found = spearman_entries(observed)
    for at, group in enumerate(planned.copula_groups()):
        pairs = [(a, b) for a, b in stated if a in group and b in group]
        standard_errors = correlation_standard_errors(len(pairs))
        for a, b in pairs:
            value, theirs = stated[a, b]['value'], found.get((a, b))
            if theirs is not None:
                least = standard_errors * change_spread(stated[a, b], theirs)
                compared = Compared(abs(theirs['value'] - value), value, theirs['value'], least_threshold=least)
                yield Measurement(a, compared, paired_with=b, group=at)
            else:
                missing = f'the other profile states no Spearman correlation between {a} and {b}, which it writes from enough rows'
                yield Measurement(a, Unmeasured(missing, value), paired_with=b, group=at)


def correlation_standard_errors(pairs: int) -> float:
    """How many standard errors of its change a pair of a copula group of `pairs` stated pairs may move: the two-sided
    Bonferroni bound at `CORRELATION_FAMILY_LEVEL`, and at least `CORRELATION_STANDARD_ERRORS`."""
    bonferroni = statistics.NormalDist().inv_cdf(1 - CORRELATION_FAMILY_LEVEL / (2 * max(pairs, 1)))
    return max(CORRELATION_STANDARD_ERRORS, bonferroni)


def change_spread(stated: dict[str, Any], theirs: dict[str, Any]) -> float:
    """The standard error of the change between a correlation two profiles state, each from its own sample of the same
    data: the variance of a row's influence the other measured, over each sample's rows. Nothing where either lacks one."""
    variance, rows, their_rows = theirs.get('influence_variance'), stated.get('sample_rows'), theirs.get('sample_rows')
    if variance is None or not rows or not their_rows:
        return 0.0
    return math.sqrt(variance / rows + variance / their_rows)


def spearman_entries(document: Document) -> dict[tuple[str, str], dict[str, Any]]:
    """Each Spearman correlation the profile states, by its columns in the order it names them."""
    correlations = (document.get('dataset') or {}).get('correlations') or []
    return {(entry['a'], entry['b']): entry for entry in correlations if entry.get('method') == 'spearman'}


# Each share of the other profile is smoothed by this before the divergence is taken, so a child value it holds no row
# of costs a bounded amount.
KL_SMOOTHING = 1e-3


def conditional_divergences(source: Document, observed: Document) -> Iterator[Measurement]:
    """For each conditional table the engine draws from the source, the Kullback-Leibler divergence of the other
    profile's shares of the child within each given value from the source's, weighted by the given value's share of the
    source's rows, and summed. The given value adding most is named."""
    conditionals = (source.get('dataset') or {}).get('conditionals') or []
    if not conditionals:
        return
    planned = source_plan(source)
    if isinstance(planned, Unmeasured):
        yield Measurement(None, planned)
        return
    set_aside = set(planned.set_aside())
    theirs = {(entry['given'], entry['column']): entry for entry in (observed.get('dataset') or {}).get('conditionals') or []}
    columns = {column['name']: column for column in source.get('columns') or []}
    for at, conditional in enumerate(conditionals):
        if f'/dataset/conditionals/{at}' in set_aside:
            continue
        given, child = conditional['given'], conditional['column']
        other = theirs.get((given, child))
        if other is None:
            missing = f'the other profile states no conditional table of {child} given {given}, which it writes from k_min rows a cell'
            yield Measurement(child, Unmeasured(missing), paired_with=given)
            continue
        weights = given_weights(conditional, category_shares(columns.get(given) or {}) or {})
        rows = other.get('fractions') or {}
        added = {}
        for value, shares in conditional['fractions'].items():
            held = rows.get(value, other.get('other_fractions'))
            if held is None:
                missing = f"the other profile's conditional table of {child} given {given} holds no row for {value} and no other row"
                yield Measurement(child, Unmeasured(missing), paired_with=given, given_value=value)
                break
            added[value] = weights[value] * divergence(shares, held)
        else:
            worst = max(added, key=added.__getitem__)
            yield Measurement(child, Compared(sum(added.values())), paired_with=given, given_value=worst)


def given_weights(conditional: dict[str, Any], shares: Mapping[Any, float]) -> dict[str, float]:
    """Each listed given value's share of the given column's values, scaled to sum to 1, or equal shares where the column
    lists none."""
    held = {value: shares.get(value, 0.0) for value in conditional['fractions']}
    total = sum(held.values())
    if not total:
        return {value: 1 / len(held) for value in held}
    return {value: share / total for value, share in held.items()}


def divergence(p: Mapping[str, float], q: Mapping[str, float]) -> float:
    """KL(p ‖ q) over `p`'s values and the rest of each as one more, `q` smoothed by `KL_SMOOTHING`."""
    values = [*p]
    shares_p = [p[value] for value in values] + [max(0.0, 1 - sum(p.values()))]
    shares_q = [q.get(value, 0.0) for value in values] + [max(0.0, 1 - sum(q.get(value, 0.0) for value in values))]
    smoothed = [(share + KL_SMOOTHING) / (1 + KL_SMOOTHING * len(shares_q)) for share in shares_q]
    return sum(share * math.log(share / held) for share, held in zip(shares_p, smoothed, strict=True) if share > 0)


METRICS = (
    Metric(
        'ks',
        'the Kolmogorov-Smirnov distance, the largest gap between two cumulative distributions at the points the source states',
        Bound.AT_MOST,
        0.05,
        per_column(kolmogorov_smirnov),
    ),
    Metric(
        'tvd',
        "the total variation distance between the shares of the source's listed values, or a date's months, weekdays and hours, "
        'beyond what sampling puts between two profiles of one distribution',
        Bound.AT_MOST,
        0.05,
        total_variation,
    ),
    Metric(
        'null_fraction_delta',
        'the difference in the share of values that are null, beyond what sampling puts between two profiles of one rate',
        Bound.AT_MOST,
        0.01,
        null_rate_changes,
    ),
    Metric(
        'zero_fraction_delta',
        'the difference in the share of non-null values that are zero, beyond what sampling puts between two profiles of one rate',
        Bound.AT_MOST,
        0.01,
        zero_rate_changes,
    ),
    Metric(
        'distinct_ratio_delta',
        'how far the distinct values per row fall outside the range the source allows at this many rows, relative to it, '
        'judged no finer than one value',
        Bound.AT_MOST,
        0.10,
        per_column(distinct_ratio_change),
    ),
    Metric(
        'boundary_adherence',
        "the share of values inside the source's outer histogram edges, judged less the share its extremes leave beyond them",
        Bound.AT_LEAST,
        0.99,
        boundary_adherences,
    ),
    Metric(
        'files_delta',
        "the change in the file count, relative to the source's scaled to the rows checked",
        Bound.AT_MOST,
        0.10,
        file_count_change,
    ),
    Metric(
        'rows_per_file_delta',
        "the change in the median rows per file, relative to the source's",
        Bound.AT_MOST,
        0.10,
        rows_per_file_change,
    ),
    Metric(
        'partition_fraction_delta',
        "the largest change in one of a Hive key's values' share of rows, relative to the source's",
        Bound.AT_MOST,
        0.10,
        partition_share_change,
    ),
    Metric(
        'malformed_fraction_delta',
        "the largest change in the share of rows a CSV reader rejects, or in one reason's share, relative to the source's malformed rate",
        Bound.AT_MOST,
        0.20,
        malformed_rate_change,
    ),
    Metric(
        'correlation_worst_pair_change',
        'the change in a Spearman correlation the source states between two columns of one Gaussian copula, on the pair '
        'furthest past its threshold: this one, or the standard errors of the change a group of its pairs allows where '
        'that is more',
        Bound.AT_MOST,
        CORRELATION_THRESHOLD,
        correlation_changes,
        pairs=True,
    ),
    Metric(
        'conditional_kl',
        "the Kullback-Leibler divergence of a conditional table's shares from the source's, weighted by each given value's "
        'share, naming the given value adding most',
        Bound.AT_MOST,
        0.05,
        conditional_divergences,
        pairs=True,
    ),
)
METRICS_BY_NAME = {metric.name: metric for metric in METRICS}
# The metrics comparing the files with the source's layout.
LAYOUT_METRICS = frozenset(
    metric.name for metric in METRICS if metric.measure in (file_count_change, rows_per_file_change, partition_share_change)
)
