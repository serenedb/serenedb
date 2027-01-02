---
redirect_from:
    - /docs/sql/statements/create_text_search_dictionary/sql
title: "sql: an SQL expression as an analyzer"
sidebar_label: sql
description: "Turn an SQL expression into a text search analyzer with the sql template: a function call or a lambda that returns one token or a list of them."
split: headings
sidebar_position: 3
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

# sql: an SQL expression as an analyzer

The `sql` template derives the tokens of a value by evaluating a scalar expression over it. The expression returns either one token or a list of tokens, which turns the built-in SQL functions into an analyzer: `lower`, `trim`, `regexp_split_to_array`, `string_split`, `replace`, a `CASE`, a cast. Use it for a transformation no other template offers — a split rule a single regular expression cannot express, a token derived from a structured value, or normalization with the same function the rest of the schema uses.

There are two spellings, and neither names the value. A **call** at a stage position takes the value as its first argument, so `AS string_split(' ')` splits on spaces and `AS split_text_csv(',') | upper()` upper-cases each token. A **lambda** names the value, for everything a call cannot express: an operator, a cast, a `CASE`, or a value that is not the first argument. Write it `(lambda x: <expression>)`, as in `(lambda x: x || '!')` or `(lambda x: nullif(x, 'skip'))`.

The parentheses around a lambda are needed whenever another stage follows it, because the body would otherwise swallow the rest of the chain. A few functions have their own SQL grammar and cannot be written with no arguments at all — `trim()` and `nullif()` are parse errors — so those need the lambda form too.

In a query, an SQL stage is written as a lambda: it is a step of a `|` chain, an element of a list, the base of a wrapping template or the tokenizer [`ts_lexize`](../../functions/search/full-text.md#ts_lexize) runs, as in `ts_lexize(split_text() | (lambda x: upper(x)), 'a b')` or `ts_lexize([split_text(), (lambda x: upper(x))], 'a b')`.

A view can use nested built-in calls in a lambda. For example, `ts_lexize((lambda x: upper(trim(x))), '  oak  ')` returns `{OAK}` both in a query and in a view.

For why a dictionary is written as an SQL expression, and how every stage of a chain is also a scalar function you can try in a `SELECT`, see [A text search dictionary is an SQL expression](https://serenedb.com/blog/text-search-dictionary-expressions).

## Options

| Option | Type | Default | Description |
|---|---|---|---|
| `EXPRESSION` | string | **required** | Scalar expression over the value: `VARCHAR` when the dictionary tokenizes text, `BLOB` when it tokenizes bytes. It returns one token per value, or a list, which is one token per element. Built-in functions only, no subqueries, no parameters, no volatile functions, nothing that depends on session settings |

The option is never written out: a `sql` stage is written as a call or a lambda, never as `sql(...)`, which fails with `unknown stage "sql"` because there is neither a template nor a function of that name.

A lambda parameter may appear any number of times. Nothing else is in scope, so a column reference fails.

`CREATE TEXT SEARCH DICTIONARY` checks the expression, so a malformed or disallowed expression is rejected by the statement that creates the dictionary:

- `a lambda stage takes exactly one parameter` — the lambda names none or several.
- `"$1" is not available in an SQL stage` — any placeholder, positional or named; `column "input" is not available in an SQL stage` — a reference to `input`. The value is the implicit first argument of a call or the parameter of a lambda.
- `a lambda stage "<lambda>" does not use its parameter` — the body does not read the value; `keyword()` keeps the value as it is.
- `sql: subqueries are not allowed` — a `SELECT` inside the expression.
- `unknown stage "<name>"` — a call at a stage position whose name is neither a template nor a function of any catalog. The hint suggests the nearest template name when there is one.
- `text search dictionary "<name>" takes no arguments` — a call on a stored dictionary's name. Write the name without parentheses.
- `sql: function "<name>": only built-in functions are allowed` — the function is qualified with a database or with a schema other than `pg_catalog`, or its name is not a built-in scalar function, macro or aggregate. An unqualified name is resolved among the built-in functions only, which is why a user-defined function is rejected whether it is qualified or not.
- `sql: text-search function "<name>" is not allowed in a sql tokenizer expression (it would recurse into the tokenizer)` — any function whose name starts with `ts_`, anywhere in the expression, since calling one would re-enter the tokenizer.
- `sql: functions in the expression must be immutable` — `random()`, `now()` and the like. The same value has to produce the same tokens every time.
- `sql: <message>` — any other expression SQL refuses here: an unknown column, a call whose argument types no overload of the function accepts, an aggregate, a window function. The expression follows the rules of a `CHECK` constraint, so some of these messages mention check constraints.

The template supports the `FREQUENCY`, `POSITION` and `NORM` [feature flags](./index.md#feature-flags). `OFFSET` is rejected with `Unsupported index features are specified: offset`, because an expression result carries no offsets back into the source value; a [`pipeline`](./pipeline.md) that contains a `sql` step loses offsets for the same reason.

## Tokenization

The return type decides the token shape. A scalar result is exactly one token per value; a list or an array is one token per element, emitted in order. A `VARCHAR` or `BLOB` value is the token as it is, and a value of any other type becomes its text, as a cast to `VARCHAR` writes it: `(lambda x: length(x))` emits `3` for `abc`, and `(lambda x: x::INET)` emits an address in its canonical form, `2001:db8::1/128` for both `2001:0DB8::0001` and `2001:db8::1`.

Token content is verbatim. The template applies no case folding, accent folding, stemming, stopword filtering or trimming, and imposes no length limit, truncation, padding or marker bytes. Whatever bytes the expression returns become the term, so casing and accents are entirely the expression's business — `lower()`, `strip_accents()`. The original value does not survive on its own, since only the result is emitted, unless the expression keeps it as `(lambda x: list_value(x, lower(x)))` does. An empty string the expression produces is emitted as an empty token; the template filters nothing.

Positions are dense: with `POSITION` enabled the tokens of a value are numbered consecutively from `1` in emission order, one per token, with no gaps and no stacked positions, so a phrase query matches the order the expression produced.

| Input | `EXPRESSION` | Tokens |
|---|---|---|
| `Hello, World! FOO bar` | `(lambda x: regexp_split_to_array(lower(x), '\W+'))` | `hello`, `world`, `foo`, `bar` |
| `Foo BAR baz` | `lower() \| string_split(' ')` | `foo`, `bar`, `baz` |
| `  hello  ` | `(lambda x: upper(trim(x)))` | `HELLO` |
| `Ab` | `(lambda x: list_value(upper(x), NULL, lower(x)))` | `AB`, `ab` |
| `skip` | `(lambda x: nullif(x, 'skip'))` | _(none — the value is rejected)_ |
| `ab` | `(lambda x: x::BLOB)` | one `BLOB` token holding the two bytes of `ab` |
| `abc` | `(lambda x: [length(x), length(x) * 2])` | `3`, `6` |
| `from 10.0.0.1 to 2001:DB8:0:0::1` | `(lambda x: TRY_CAST(string_split(x, ' ') AS INET[]))` | `10.0.0.1/32`, `2001:db8::1/128` |

A `NULL` result rejects the value, which then contributes no tokens at all; `ts_lexize` and the tokenizer functions return `NULL` for a rejected value, while a value that is accepted but produces no tokens returns an empty array. A `NULL` element inside a list is dropped on its own and the surrounding elements are still emitted. An empty list accepts the value and produces no tokens. `NULL` rows never reach the expression. Watch for `NULL` constants in null-propagating functions: `(lambda x: replace(x, NULL, 'x'))` is `NULL` for every value, so every value is rejected.

A `BLOB`-returning expression types the tokens as `BLOB`, and their bytes are indexed as raw byte terms — the template performs no UTF-8 validation or conversion of its own. `ts_lexize` then returns `BLOB[]`, and the dictionary name has to be a constant: `ts_lexize` refuses a non-constant name for a dictionary that produces `BLOB` tokens. A step of a [`pipeline`](./pipeline.md) after it reads those bytes.

The expression's argument has the type of the value it reads: on a `BYTEA` column, and after a step that emits bytes, it is `BLOB`. `(lambda x: hex(x))` then indexes the column's raw bytes, while an expression that only takes text, such as `(lambda x: upper(x))`, refuses the index because `upper` has no `BLOB` form. `CREATE TEXT SEARCH DICTIONARY` refuses an expression only when it takes neither `VARCHAR` nor `BLOB`.

A user-defined type the expression names is looked up through the `search_path` of the session that creates the dictionary and stored with its schema, so the dictionary reads the same type in every session: with `search_path = s1`, `(lambda x: x::mood)` is stored as `(lambda x: CAST(x AS s1.mood))`, and `EXPORT DATABASE` writes it so. A tokenizer value in a query looks the type up through the session's `search_path`, as the rest of the query does; in a `CHECK` constraint, a `DEFAULT` or a view it looks it up as the rest of that object's expression does, in the object's own schema, whichever session runs it, and on a temporary table or in a temporary view through the session's `search_path`.

- `sql: the expression depends on the session` — the result would follow from a setting rather than from the value alone, as `x::VARCHAR` on `BLOB` does through `bytea_output` and a cast to `TIMESTAMPTZ` does through `TimeZone`. A result whose text depends on a setting is refused the same way: a `TIMESTAMPTZ`, or a `STRUCT` holding a `BLOB`.

An error raised while the expression runs — a failed cast, an invalid regular expression argument — is not caught by the template. It propagates out of the statement that was analyzing the value, whether that is `INSERT`, `CREATE INDEX` or `ts_lexize`. `TRY` around `ts_lexize` returns `NULL` for the values the expression fails on.

As a step of a [`pipeline`](./pipeline.md) the expression runs once per token the previous step produced: that token is what the stage receives, and the result replaces it. A scalar result rewrites the token one-to-one, a list result fans it out.

## Examples

### A list result, one token per element

`regexp_split_to_array` splits the lowercased value on runs of non-word characters, and each element of the list becomes a token:

<SqlLogicTest id="reference/sql/statements/create-text-search-dictionary/sql/example_001" />

### A scalar result, one token per value

A scalar expression is a normalizer: the whole value comes out as a single token, trimmed and uppercased.

<SqlLogicTest id="reference/sql/statements/create-text-search-dictionary/sql/example_002" />

### Inside a pipeline

A `sql` first step splits and lowercases, then a [`remove_stopwords`](../../functions/search/tokenizers/remove-stopwords.md) second step filters the tokens it produced:

<SqlLogicTest id="reference/sql/statements/create-text-search-dictionary/sql/example_003" />

<a id="expression-form"></a>

### Calls in place of a lambda

`lower` and `string_split` take the value as their first argument, so the same pipeline needs no lambda. Each call is a step of its own:

<SqlLogicTest id="reference/sql/statements/create-text-search-dictionary/sql/example_004" />

### Values of other types

A result that is neither text nor bytes becomes its text. Here the words of a log line that parse as addresses come out in their canonical form, and the other words are dropped, so a query for an address finds the line however either of them spells it:

<SqlLogicTest id="reference/sql/statements/create-text-search-dictionary/sql/example_006" />

## See also

- [`split_by_pattern`](../../functions/search/tokenizers/split-by-pattern.md) — split or extract with a regular expression, without a SQL expression
- [`filter_tokens`](../../functions/search/tokenizers/filter-tokens.md) — drop tokens with an SQL predicate while keeping their offsets
- [keyword](./keyword.md) — keep the whole value as one verbatim token
- [`normalize_tokens`](../../functions/search/tokenizers/normalize-tokens.md) — case and accent normalization as built-in options
- [pipeline](./pipeline.md) — chain `sql` with other analyzers
- [CREATE TEXT SEARCH DICTIONARY](./index.md)
- [A text search dictionary is an SQL expression](https://serenedb.com/blog/text-search-dictionary-expressions) — pipelines, unions and SQL stages, and a function for every stage
