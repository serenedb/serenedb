---
redirect_from:
    - /docs/sql/indexes/inverted/ranking
title: "Relevance ranking: BM25, TF-IDF, boosting"
sidebar_label: Ranking
description: "Order full-text matches by relevance with BM25, TF-IDF or other scorers in ORDER BY. Boost clauses with ^ and enable WAND pruning with optimize_top_k."
sidebar_position: 5
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";

[Matching](./full-text-search.md) answers a yes/no question — does a row match? **Ranking** answers a different one — *how well* does it match? — and orders the results accordingly. The two are separate steps: a `WHERE col @@ query` filter selects the matching rows, and a scorer in `ORDER BY` sorts them by relevance.

<DocCallout type="tip">

Most scorers weigh how often the query's terms occur in each row, which the index records only when the column's dictionary enables the `frequency` [feature flag](./text-analysis.md#token-positions-and-feature-flags). Without it, every row that matches a term scores the same for that term, so enable `frequency` to rank by how often terms occur. Every scorer takes the index's `tableoid` as its first argument and returns a `FLOAT`.

</DocCallout>

## Scoring with BM25

Okapi [`BM25`](../reference/sql/functions/search/scoring.md) is the standard relevance scorer: [What is BM25](./bm25-vs-tf-idf.md#what-is-bm25) explains its formula and its `k1` and `b` parameters. Use it in `ORDER BY`, highest score first:

<SqlLogicTest id="search/relevance/example_001" />

## Other scorers

SereneDB ships several scorers; [`TFIDF`](../reference/sql/functions/search/scoring.md) is the classic alternative:

<SqlLogicTest id="search/relevance/example_002" />

| Scorer | Parameters (defaults) | Notes |
|---|---|---|
| `BM25` | `k1` (1.2), `b` (0.75) | Okapi BM25; `b = 0` disables length normalization (BM15) |
| `TFIDF` | `with_norms` (false) | Classic TF-IDF |
| `lm_jm` | `lambda` (0.1) | Language model, Jelinek-Mercer smoothing |
| `lm_dirichlet` | `mu` (2000) | Language model, Dirichlet smoothing |
| `indri_dirichlet` | `mu` (2000) | Indri-style Dirichlet (no floor clamp) |
| `dfi` | `measure` (`'standardized'`) | Divergence-from-independence; also `'saturated'`, `'chi_squared'` |
| `raw_tf` / `raw_boost` / `raw_dl` | — | Raw term frequency, boost and document length |
| `idf` | — | Inverse document frequency of the matched terms: rows that match the same terms score the same |
| `constant` | `value` (1) | The same `value` for every match, times its boost |

## Boosting

The `^` operator multiplies a sub-query's contribution to the score, so you can weight some clauses above others. Here a title match is boosted so it outranks a description-only match:

<SqlLogicTest id="search/relevance/example_004" />

To put chosen rows above every scored match instead, see [Pinned Results](./recipes/ranking/pinned-results.md).

## Top-K queries and WAND pruning

The common shape `ORDER BY <scorer> DESC LIMIT k` returns the best `k` matches. Creating the table with the [`optimize_top_k` table option](../reference/sql/statements/create-table.md#table-options) enables **WAND** pruning, which skips candidates that provably cannot reach the top `k`; an index over a view takes the option in its own [`CREATE INDEX ... WITH`](../reference/sql/statements/create-index.md#index-options):

```sql
CREATE TABLE movies (
    id INTEGER PRIMARY KEY,
    title VARCHAR,
    description VARCHAR,
    genre VARCHAR
) WITH (optimize_top_k = 'bm25(1.2, 0.75)');
```

<SqlLogicTest id="search/relevance/example_003" />

Pruning engages only when all of the following hold; otherwise the query still runs correctly, just without the optimization:

- the query is `ORDER BY <scorer>(idx.tableoid) DESC` with a `LIMIT`;
- the scorer can use the stored score bounds (see the table below);
- the filter is a single term, an `OR` of terms that any one term satisfies, an `AND` of terms, one or more terms with `AND NOT` exclusions (`a AND NOT b`), one required term with optional terms that only add to the score (`to_tsquery('+fox quick')`), or a phrase without slop. Such an `OR` may also hold phrases without slop, and [pattern matches](../reference/sql/functions/search/scoring.md#patterns) that score their constant, the default, as in `'climate'::tsquery || ts_starts_with('clim')`. An `AND` that also holds phrases without slop or such `OR`s, like `(a OR b) AND (c OR d)`, is pruned when enough rows match for pruning to pay off. An `OR` prunes only when the scores of its terms add up: one that keeps the best score of its terms is not pruned, such as a fuzzy [`ts_levenshtein`](../reference/sql/functions/search/full-text.md#ts_levenshtein) match that expands to several terms, a word whose dictionary gives synonyms, or a group with [`::merge('max')`](../reference/sql/functions/search/scoring.md#merge). Nor are a phrase with slop or with a fuzzy `ts_levenshtein` part that matches words other than its own, an `OR` with an `AND` among its branches, and an `OR` that needs more than one but not all of its terms ([`ts_any(list, k)`](../reference/sql/functions/search/full-text.md#ts_any) or [`::min_match(k)`](../reference/sql/functions/search/full-text.md#min-match) with `k` above 1). A phrase on a column without `position` ([phrases without positions](./full-text-search.md#phrases-without-positions)) is pruned only as the whole filter, when at least one of its parts is a plain word, it has no `[min, max]` or `[min, NULL]` gaps, and its dictionary puts one token at each position, which synonym and n-gram dictionaries don't.

`optimize_top_k` stores the kind of score bound that the scorer it names needs, and every scorer that needs the same kind can use it. So `lm_dirichlet` with another `mu`, or `BM25` with another `k1`, prunes too:

| `optimize_top_k` names | `ORDER BY` scorers that prune |
| :--- | :--- |
| `raw_tf`, `TFIDF` with `with_norms` false, or `BM25` with `b = 0` | `raw_tf`, `TFIDF` with `with_norms` false, `BM25` with `b = 0` |
| `lm_jm`, `TFIDF` with `with_norms` true, or `BM25` with `b = 1` | `lm_jm`, `TFIDF` with `with_norms` true, `BM25` with `b = 1` |
| `lm_dirichlet` or `dfi` | `lm_dirichlet`, `dfi` |
| `BM25` with any other `b` | `BM25` with the same `b` |

`BM25` with `k1 = 0`, `indri_dirichlet`, `raw_boost`, `raw_dl`, `idf` and `constant` have no score bounds, so naming them in `optimize_top_k` stores none, and ranking by them never uses WAND pruning.

Without WAND pruning (no `optimize_top_k`, or an `ORDER BY` scorer that can't use the stored bounds), a ranked query with a `LIMIT` still stops once it has `k` rows when every match gets the same score, as with a [`ts_like`](../reference/sql/functions/search/full-text.md#ts_like) pattern. A phrase without slop still skips the rows where its words occur too few times to reach the top `k`. On a column with `norm`, that skip takes a row where the phrase matches `n` times to hold at least `n` positions. A phrase with a `[min, max]` gap counts every combination of positions that fits, so `ts_phrase('a', [0, 4], 'b')` matches `a a a b b b` 9 times in 6 positions, and such a row can be skipped although it ranks higher; with `sdb_disable_top_k_optimization` on, it ranks correctly.

The bounds of `lm_dirichlet` and `dfi` require that no term occurs in a row more often than the row's `norm` counts positions. A dictionary that emits one term more than once at a position, such as a union whose parts produce the same token (`[split_text_csv(' '), keyword()]` on a one-word value), breaks that, and pruning can then skip the best row; without `optimize_top_k`, or with `sdb_disable_top_k_optimization` on, such a column ranks correctly.

`EXPLAIN` shows `Top: k, optimized` on the scan (`Top: k, offset n, optimized` when the query has an `OFFSET`) when the first two conditions hold, plus a `Bounds:` row that names the index's scorer when it differs from the `ORDER BY` scorer; it doesn't check the filter's shape. The scan returns the answer rows already ranked, so no separate `TOP_N` operator sits above it. The [`sdb_disable_top_k_optimization` session setting](./visibility-and-maintenance.md#session-settings) turns it off at query time.

Any other ranked query — an ascending order, a scorer the scan cannot rank by, or a filter on a column that is not indexed — ranks the matches in a `TOP_N` above the scan. Columns the query returns but does not order or filter by are then read only for the `k` rows the `TOP_N` keeps, by a `LOOKUP_JOIN` above it (two, when it reads columns the index stores from the index and other columns from the source — see [Inspecting the query plan](./full-text-search.md#inspecting-the-query-plan)), so wide columns cost the same whether the query matches ten rows or a million. This holds for `k` up to [`late_materialization_lookup_max_rows`](../reference/settings.md#query-execution-and-the-optimizer) (2048 by default).

## Tie-breaking

Scores can tie. Add further `ORDER BY` columns after the scorer for a deterministic order — typically the primary key:

```sql
SELECT id, title
FROM movies_idx
WHERE description @@ 'galaxy'
ORDER BY BM25(movies_idx.tableoid) DESC, id;
```

## Combining ranked queries

To blend a lexical (BM25) ranking with a [vector](./vector-search.md) ranking — or any two ranked result sets — use **Reciprocal Rank Fusion**, which combines *ranks* rather than incomparable scores. See [Hybrid Search](./hybrid-search.md#score-fusion) and the [Reciprocal Rank Fusion](./recipes/ranking/reciprocal-rank-fusion.md) recipe.

## See also

- [Full-Text Search](./full-text-search.md) — matching and query construction
- [Scoring functions](../reference/sql/functions/search/scoring.md) — full scorer reference
- [Text Analysis](./text-analysis.md#token-positions-and-feature-flags) — the `frequency` and `norm` flags scorers read
- [BM25 vs TF-IDF](./bm25-vs-tf-idf.md) — how the two scorers differ, and parameter tuning
- [Collapsing and Grouping Results](./recipes/results/grouping.md) — the best match per category, or the top N hits per group
