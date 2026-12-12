---
title: "SQL regular expressions (regex): match, extract, replace"
sidebar_label: Regular Expressions
description: "Match, extract and replace text with a regex in SQL: the ~ operators, regexp_extract and regexp_replace. Lists the options and the pattern syntax."
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

A regular expression, or regex, is a pattern that describes text. In SQL, `text ~ 'pattern'` tests whether the text contains a match, `regexp_extract` returns the part that matches, and `regexp_replace` replaces it:

<SqlLogicTest id="sql/functions/regular_expressions/overview" />

In these patterns, `\d` stands for a digit and `+` for one or more of them. [Regular expression syntax](#regular-expression-syntax) lists more elements. The option `'g'` tells `regexp_replace` to replace every match.

The operators [`LIKE`](../../sql/functions/pattern_matching/index.md#like), [`SIMILAR TO`](../../sql/functions/pattern_matching/index.md#similar-to) and [`GLOB`](../../sql/functions/pattern_matching/index.md#glob) also test text against a pattern.

## Regular expression functions {#functions}

| To | Use |
| --- | --- |
| Test whether text contains a match | [`~`, `~*`, `!~` and `!~*`](#test-whether-text-matches-a-regex), [`regexp_like`](#regexp_likestring-regex-options), [`regexp_matches`](#regexp_matchesstring-pattern-options) |
| Test whether the whole text matches | [`regexp_full_match`](#regexp_full_matchstring-regex-options) |
| Get the first match, or its groups | [`regexp_extract`](#regexp_extractstring-pattern-group--0-options), [`regexp_match`](#regexp_matchstring-regex), [`regexp_substr`](#regexp_substrstring-regex-start) |
| Get every match | [`regexp_extract_all`](#regexp_extract_allstring-regex-group--0-options) |
| Replace matches | [`regexp_replace`](#regexp_replacestring-pattern-replacement-options) |
| Split text at the matches | [`regexp_split_to_array`](#regexp_split_to_arraystring-regex-options), [`regexp_split_to_table`](#regexp_split_to_tablestring-regex-options) |
| Count or locate matches | [`regexp_count`](#regexp_countstring-regex-start), [`regexp_instr`](#regexp_instrstring-regex-start-n) |
| Use text in a pattern as it is | [`regexp_escape`](#escape-special-characters-in-a-regex) |

Many examples on this page use this table:

<SqlLogicTest id="sql/functions/regular_expressions/messages" />

## Test whether text matches a regex

`text ~ pattern` is `true` when the pattern matches any part of the text. This query finds the messages that contain an order number:

<SqlLogicTest id="sql/functions/regular_expressions/match_operator" />

| Operator | `true` when |
| --- | --- |
| `text ~ pattern` | the text contains a match |
| `text ~* pattern` | the text contains a match when letter case is ignored |
| `text !~ pattern` | the text contains no match |
| `text !~* pattern` | the text contains no match, even when letter case is ignored |

When the text or the pattern is `NULL`, the result is `NULL`. `WHERE` keeps only rows for which the condition is `true`, so the message without a body is missing here too:

<SqlLogicTest id="sql/functions/regular_expressions/no_match_operator" />

`ANY` tests the text against every pattern in an array. The row is kept when one of them matches:

<SqlLogicTest id="sql/functions/regular_expressions/several_patterns" />

The text must be of type `TEXT`. Cast other values first, as in `customer_id::TEXT ~ '^10'`.

### Match the whole text

`^` matches the start of the text and `$` its end. A pattern with both matches only when nothing else is in the text:

<SqlLogicTest id="sql/functions/regular_expressions/whole_value" />

### `regexp_like(string, regex[, options])`

Returns `true` if the string contains a match, as `~` does. It also takes [options](#options-for-regular-expression-functions), such as `'i'` to ignore letter case:

<SqlLogicTest id="sql/functions/regular_expressions/regexp_like" />

### `regexp_matches(string, regex[, options])` {#regexp_matchesstring-pattern-options}

Returns `true` if the string contains a match, with the same result as `regexp_like`. A match in any part of the string is enough, while `SIMILAR TO` is `true` only for a match of the whole string. Use `^` and `$` to test the whole string:

<SqlLogicTest id="sql/functions/regular_expressions/regexp_matches" />

In PostgreSQL, `regexp_matches` returns the matching text. For a test that works in both databases, use `~` or `regexp_like`.

### `regexp_full_match(string, regex[, options])`

Returns `true` if the pattern matches the whole string. The pattern needs no `^` and `$`:

<SqlLogicTest id="sql/functions/regular_expressions/regexp_full_match" />

<a id="using-regexp_extract"></a>

## Extract text with a regex

These functions return text that matches a pattern. A group is a part of the pattern in parentheses, such as the digits in `ORD-(\d+)`.

| Function | Returns | Without a match |
| --- | --- | --- |
| `regexp_extract` | The first match, or one of its groups | An empty string |
| `regexp_extract` with a list of names | The groups of the first match as a struct | A struct of empty strings |
| `regexp_extract_all` | Every match, or one group of every match, as an array | An empty array |
| `regexp_match` | The groups of the first match as an array | `NULL` |
| `regexp_substr` | The first match | `NULL` |

### `regexp_extract(string, regex[, group][, options])` {#regexp_extractstring-pattern-group--0-options}

Returns the first match. With `group`, it returns one group of that match, where `1` is the first group in the pattern. The default `0` stands for the whole match:

<SqlLogicTest id="sql/functions/regular_expressions/regexp_extract" />

The result is an empty string when nothing matches, when the group took no part in the match, and when the pattern has no such group. The option `'k'` returns the string itself when nothing matches:

<SqlLogicTest id="sql/functions/regular_expressions/regexp_extract_keep" />

`group` is a constant from 0 to 9. Options can also follow the pattern directly, as in `regexp_extract(body, 'ord-\d+', 'i')`.

### `regexp_extract(string, regex, name_list[, options])` {#regexp_extractstring-pattern-name_list-options}

Returns the groups of the first match as a [struct](../../sql/data_types/struct.md) whose fields have the names in the list:

<SqlLogicTest id="sql/functions/regular_expressions/regexp_extract_names" />

[`unnest`](../../reference/sql/select/unnest.md#unnesting-structs) turns the fields into columns:

<SqlLogicTest id="sql/functions/regular_expressions/regexp_extract_columns" />

Every field is of type `TEXT`. When nothing matches, every field is an empty string. With fewer names than groups, the struct holds the first groups. More names than groups are an error:

<SqlLogicTest id="sql/functions/regular_expressions/regexp_extract_names_error" />

The pattern and the names must be constants.

### `regexp_extract_all(string, regex[, group[, options]])` {#regexp_extract_allstring-regex-group--0-options}

Returns an array with every match, or with one group of every match:

<SqlLogicTest id="sql/functions/regular_expressions/regexp_extract_all" />

`unnest` returns the matches as rows:

<SqlLogicTest id="sql/functions/regular_expressions/regexp_extract_all_rows" />

Each search starts where the last match ended, so matches don't overlap. A group that took no part in a match is `NULL`. A group number that the pattern doesn't have is an error when something matches.

Options come after the group, so pass the group too, as in `regexp_extract_all(body, 'ord-\d+', 0, 'i')`.

### `regexp_extract_all(string, regex, name_list[, options])`

Returns the groups of every match as an array of structs:

<SqlLogicTest id="sql/functions/regular_expressions/regexp_extract_all_names" />

### `regexp_match(string, regex)`

Returns the groups of the first match as a text array. If the pattern has no groups, the array holds the whole match. If nothing matches, the result is `NULL`:

<SqlLogicTest id="sql/functions/regular_expressions/regexp_match" />

`regexp_match` takes no options. To ignore letter case, start the pattern with `(?i)`.

### `regexp_substr(string, regex[, start])`

Returns the first match, or `NULL` if nothing matches. `start` is the position of the character where the search begins. [`substring(string FROM regex)`](../../reference/sql/functions/text.md#substringstring-pattern) is similar, and returns the first group if the pattern has one:

<SqlLogicTest id="sql/functions/regular_expressions/regexp_substr" />

<a id="using-regexp_replace"></a>

## Replace text with a regex

`regexp_replace` replaces one match or all of them. The replacement can contain parts of the text that matched.

### `regexp_replace(string, regex, replacement[, options])` {#regexp_replacestring-pattern-replacement-options}

Returns the string with the first match replaced. The option `'g'` replaces every match:

<SqlLogicTest id="sql/functions/regular_expressions/regexp_replace" />

An empty replacement deletes the matches:

<SqlLogicTest id="sql/functions/regular_expressions/regexp_replace_clean" />

A string without a match is returned as it is.

### Use groups in the replacement

These codes insert parts of the match into the replacement:

| Code | Inserts |
| --- | --- |
| `\1` to `\9` | The text of the group with that number |
| `\&` | The whole match |
| `\\` | A backslash |

<SqlLogicTest id="sql/functions/regular_expressions/regexp_replace_groups" />

A group that took no part in the match inserts nothing, and so does a group that the pattern doesn't have. Any other backslash stays in the result, as in `\0`.

## Split text with a regex

Two functions split a string at every match. One returns an array and the other a row for each part.

### `regexp_split_to_array(string, regex[, options])`

Returns the parts as an array:

<SqlLogicTest id="sql/functions/regular_expressions/regexp_split_to_array" />

The function is also called `string_split_regex` and `str_split_regex`.

Some patterns also match an empty string, as `x*` does. Such a match doesn't split at the start of the string, at its end, or right after another match. So `regexp_split_to_array('axb', 'x*')` returns `{a,b}`.

### `regexp_split_to_table(string, regex)` {#regexp_split_to_tablestring-regex-options}

Returns one row for each part, with the same parts as `regexp_split_to_array`. In `FROM`, the function can read a column of the table before it. [`WITH ORDINALITY`](../../reference/sql/select/unnest.md#keeping-track-of-list-entry-positions) adds the position of each part:

<SqlLogicTest id="sql/functions/regular_expressions/regexp_split_to_table" />

`regexp_split_to_table` takes no options. To ignore letter case, start the pattern with `(?i)`.

## Count and locate regex matches

`regexp_count` counts the matches in a string, and `regexp_instr` returns the position of a match:

<SqlLogicTest id="sql/functions/regular_expressions/count_and_position" />

### `regexp_count(string, regex[, start])`

Returns the number of matches, which don't overlap. `start` is the position of the character where the search begins.

### `regexp_instr(string, regex[, start, n])`

Returns the position of the first character of the match, or `0` if nothing matches. The first character of the string has the position `1`. With `start` and `n`, the search begins at the character `start` and returns the position of match number `n`.

## Regex options {#options-for-regular-expression-functions}

`options` is a constant text of one or more letters, such as `'gi'`:

| Option | Effect |
| --- | --- |
| `'c'` | Letter case matters. This is the default. |
| `'i'` | Letter case is ignored. |
| `'l'` | The pattern is plain text: characters such as `.` and `$` have no special meaning. |
| `'s'` | `.` also matches a line break. |
| `'m'`, `'n'` or `'p'` | `.` doesn't match a line break. This is the default. |
| `'g'` | Every match is replaced. Only for `regexp_replace`. |
| `'k'` | The string is returned when nothing matches. Only for `regexp_extract`. |

<SqlLogicTest id="sql/functions/regular_expressions/options" />

When two letters contradict each other, the last one counts. Any other letter is an error, such as `Unrecognized Regex option x`. `NULL` as options is an error too.

Functions without an `options` argument, and the operators, read settings at the start of the pattern: `(?i)` ignores letter case, `(?s)` lets `.` match a line break, and `(?m)` lets `^` and `$` match the start and the end of each line.

### Line breaks in a regex

Without options, `.` doesn't match a line break, and `^` and `$` match only the start and the end of the whole text:

<SqlLogicTest id="sql/functions/regular_expressions/line_breaks" />

## Regular expression syntax

Patterns follow the [RE2 syntax](https://github.com/google/re2/wiki/Syntax). These elements are the most common:

| Element | Matches |
| --- | --- |
| `.` | Any character except a line break |
| `[abc]`, `[a-z]` | One of the characters, or one character in the range |
| `[^abc]` | One character that isn't in the brackets |
| `\d`, `\w`, `\s` | A digit, a word character (a letter, a digit or `_`), a white space character |
| `\D`, `\W`, `\S` | A character that the lower-case form doesn't match |
| `\pL` | A letter of any alphabet |
| `a*`, `a+`, `a?` | `a` any number of times, at least once, at most once |
| `a{3}`, `a{2,4}`, `a{2,}` | `a` three times, two to four times, at least twice |
| `a\|b` | `a` or `b` |
| `(ab)` | `ab`, as a group that functions can return |
| `(?:ab)` | `ab`, without a group to return |
| `^`, `$` | The start and the end of the text |
| `\b` | The start or the end of a word |

<SqlLogicTest id="sql/functions/regular_expressions/syntax" />

Codes such as `\w` and `\b` know only ASCII characters, and so do classes such as `[[:alpha:]]`. `\w` doesn't match `é`, so use `\pL` for letters in any language. Ignoring letter case works for all letters: `'É' ~* 'é'` is `true`.

`*` and `+` take as much text as they can. A `?` after them makes them take as little as they can:

<SqlLogicTest id="sql/functions/regular_expressions/greedy" />

In a plain constant such as `'\d'`, a backslash stands for itself. In an [escape string](../../sql/data_types/literal_types.md#escape-string-literals), write it twice, as in `E'\\d'`.

### Escape special characters in a regex

To match a character such as `.`, `$` or `(` itself, put a backslash before it. `regexp_escape` does this for a whole text, for example for one that a user typed:

<SqlLogicTest id="sql/functions/regular_expressions/escape" />

### Invalid patterns

A pattern with a mistake, or one that is too large, fails the query with the SQLSTATE `2201B`. The message names the mistake:

<SqlLogicTest id="sql/functions/regular_expressions/invalid_pattern" />

When patterns come from a column, one invalid pattern fails the whole query. [`TRY`](../../sql/expressions/try.md) returns `NULL` for that row:

<SqlLogicTest id="sql/functions/regular_expressions/invalid_pattern_try" />

## Differences from PostgreSQL regular expressions

Most patterns work in both databases. These elements differ:

| Element | In SereneDB | Use |
| --- | --- | --- |
| Back references, such as `(\w)\1` | An error | |
| Lookahead and lookbehind, such as `(?=x)`, `(?!x)` and `(?<=x)` | An error | A [group](#extract-text-with-a-regex) around the part to return |
| `\m`, `\M` and `\y` | An error | `\b` for the start or the end of a word |
| `\Z` | An error | `\z` for the end of the text |
| `***=` at the start | An error | The [option](#options-for-regular-expression-functions) `'l'` for plain text |
| `\b` | The start or the end of a word. In PostgreSQL, a backspace. | |
| `.` | Any character except a line break. In PostgreSQL, any character. | `(?s)` at the start of the pattern |
| `a\|ab` | The first alternative that matches. In PostgreSQL, the longest one. | The longest alternative first |
| `\d`, `\w`, `[[:alpha:]]` | Only ASCII characters | `\pL` for any letter |

The error names the element that isn't supported:

<SqlLogicTest id="sql/functions/regular_expressions/back_reference" />

In place of a lookahead, match the text that follows and return only the group before it:

<SqlLogicTest id="sql/functions/regular_expressions/lookahead" />

The functions differ in their arguments and results:

- `regexp_matches` returns `true` or `false`. For the matching text, use [`regexp_match`](#regexp_matchstring-regex) or [`regexp_extract_all`](#regexp_extract_allstring-regex-group--0-options).
- Flags work only in the functions that have an `options` argument on this page. The letters are those of [Regex options](#options-for-regular-expression-functions).
- `regexp_replace` has no arguments for a start position and a match number.

<a id="using-regexp_matches"></a>

## Speed of regex filters

A filter with `~` or `regexp_matches` is as fast as one with `LIKE` when the pattern is a constant and consists of plain text. It can have `^` at the start and `$` at the end. It can also contain `.` and `.*` when they match line breaks, with `(?s)` or the option `'s'`:

| Fast pattern | `LIKE` pattern with the same result |
| --- | --- |
| `'shipped'` | `'%shipped%'` |
| `'^Order'` | `'Order%'` |
| `'shipped$'` | `'%shipped'` |
| `'(?s)ORD.1042'` | `'%ORD_1042%'` |
| `'(?s)^Order.*shipped'` | `'Order%shipped%'` |

A filter that ignores letter case, with `~*`, `(?i)` or the option `'i'`, is slower than `LIKE`.

On a large table, an [inverted index with `generate_wildcard_ngrams`](../../reference/sql/functions/search/tokenizers/generate-wildcard-ngrams.md#searching) makes filters with `~`, `~*` and `regexp_matches` faster.

## Limits of regular expressions {#limitations}

- A replacement can insert the groups `\1` to `\9`. In `\10`, the `0` is plain text after group 1.
- `regexp_extract` returns the groups 1 to 9 by number. For later groups, use a list of names, `regexp_match` or `regexp_extract_all`.
- A pattern can name a group, as in `(?P<year>\d{4})`, but the functions and replacements find groups only by their number.
- A count in braces is at most 1000, as in `a{1000}`.
