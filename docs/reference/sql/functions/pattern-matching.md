---
redirect_from:
    - /docs/sql/functions/pattern_matching
    - /docs/sql/functions/regular_expressions
title: "Pattern matching: LIKE and regex in SQL"
sidebar_label: Pattern matching
description: "Test text against a pattern with LIKE, SIMILAR TO, GLOB or a regex, and extract, replace or split text with regular expression functions."
sidebar_position: 4
split: headings
---

import RailroadDiagram from '@site/src/components/RailroadDiagram';
import RailroadSource from './pattern-matching.diagram.js';

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";

## Regular expressions in SQL

A regular expression, or regex, is a pattern that describes text. In SQL, `text ~ 'pattern'` tests whether the text contains a match and `~*` does the same ignoring letter case, `regexp_matches` gives the same test as a function, `regexp_extract` returns the part that matches, and `regexp_replace` replaces it:

<SqlLogicTest id="reference/sql/functions/pattern-matching/overview" />

In these patterns, `\d` stands for a digit and `+` for one or more of them, and `$` for the end of the text. [Regular expression syntax](#regular-expression-syntax) lists more elements. The option `'g'` tells `regexp_replace` to replace every match.

Parentheses make a capture group. `regexp_extract` with a group number returns only that group, and `\1` to `\9` in a `regexp_replace` replacement insert the groups, for example to reorder the parts of a date or a name:

<SqlLogicTest id="reference/sql/functions/pattern-matching/overview_groups" />

Every regex function and option is described under [Regular expressions](#regular-expressions) below.

SereneDB also tests text against a pattern in three other ways:

- the [`LIKE` operator](#like) of standard SQL, with `%` and `_` wildcards
- the [`SIMILAR TO` operator](#similar-to) of the SQL:1999 standard, which adds regex operators to `LIKE` wildcards
- the [`GLOB` operator](#glob), with the wildcards of file names

**`LIKE` or regex?** `LIKE` is enough for a fixed prefix, suffix or substring, such as `'Order%'`, and works in any SQL database. A regex is needed for character classes, repetition, alternatives and capture groups, such as `'ORD-\d{4}'`; [Speed of regex filters](#speed-of-regex-filters) shows which regex filters run as fast as `LIKE`.

## `LIKE`

<RailroadDiagram source={RailroadSource} production="rrdiagram1" />

`string LIKE pattern` is `true` when the pattern matches the whole string. `string NOT LIKE pattern` gives the opposite result, the same as `NOT (string LIKE pattern)`.

Two characters in the pattern are wildcards: `_` matches exactly one character, and `%` matches any run of characters, including none. Every other character matches only itself, so a pattern without wildcards or escape characters works like `=`.

The pattern must cover the whole string. To find text anywhere in the string, put `%` at both ends of the pattern.

<SqlLogicTest id="reference/sql/functions/pattern-matching/example_001" />

`ILIKE` works like `LIKE` but ignores letter case, following the active locale:

<SqlLogicTest id="reference/sql/functions/pattern-matching/example_002" />

<SqlLogicTest id="reference/sql/functions/pattern-matching/example_003" />

`string LIKE ANY (array)` tests the string against several patterns, and `string NOT LIKE ALL (array)` is `true` when none of them matches. [ANY, SOME and ALL](../expressions/operators.md#any-some-and-all) describes both forms.

### Escape `%` and `_`

An escape character before `%` or `_` makes it match itself. Without an `ESCAPE` clause, `LIKE`, `ILIKE` and their negations use the backslash (`\`), as PostgreSQL does: `'a\%c'` matches `a%c` and not `azc`. Before any other character, the escape character matches that character, so `\\` matches one backslash. This works the same in a `WHERE` clause on a table:

<SqlLogicTest id="reference/sql/functions/pattern-matching/example_014" />

The `ESCAPE` clause picks another escape character. Any single character works, such as `§` or `#`. `ESCAPE ''` turns escaping off, so a backslash only matches a backslash:

<SqlLogicTest id="reference/sql/functions/pattern-matching/example_015" />

Here `$` is the escape character, and the pattern looks for `50`, a literal percent sign, then `off`:

<SqlLogicTest id="reference/sql/functions/pattern-matching/example_004" />

`ILIKE` takes an `ESCAPE` clause as well:

<SqlLogicTest id="reference/sql/functions/pattern-matching/example_005" />

The function `like_escape(string, pattern, escape_character)` gives the same result as `LIKE` with an `ESCAPE` clause. It and its siblings are on the [text functions page](text.md#like_escapestring-like_specifier-escape_character).

### `LIKE` on `BYTEA` values

On [`BYTEA`](../types/binary.md) values, `LIKE` and `NOT LIKE` compare bytes, as in PostgreSQL. The pattern is read as a `BYTEA` literal, `_` matches exactly one byte and `%` any run of bytes. A character stored as two bytes in UTF-8 therefore needs two underscores:

<SqlLogicTest id="reference/sql/functions/pattern-matching/example_016" />

### Operator forms of `LIKE`

`LIKE` and `ILIKE` also have operator forms, which PostgreSQL uses as well:

<div className="docs-table-monospace">

| Operator | Keyword form |
| :------- | :----------- |
| `~~`     | `LIKE`       |
| `!~~`    | `NOT LIKE`   |
| `~~*`    | `ILIKE`      |
| `!~~*`   | `NOT ILIKE`  |

</div>

<SqlLogicTest id="reference/sql/functions/pattern-matching/operators" />

## `SIMILAR TO`

<RailroadDiagram source={RailroadSource} production="rrdiagram2" />

`string SIMILAR TO pattern` is `true` when the pattern matches the whole string, as with `LIKE`. A match of only a part of the string is not enough, which sets it apart from the [regular expression](#regular-expressions) operators. `NOT SIMILAR TO` gives the opposite result.

The pattern mixes `LIKE` wildcards with regular expression operators:

- `_` matches one character and `%` any run of characters, line breaks included, as in `LIKE`.
- `|` separates alternatives, and parentheses group them.
- `*`, `+`, `?` and `{n}` repeat the item before them, and `[...]` matches one character from a set.
- `.` is not a wildcard: it matches a period.

Other characters match only themselves.

The escape character (a backslash, unless an `ESCAPE` clause names another one) before a special character matches that character. Before a letter or a digit it gives PostgreSQL's regular-expression escape of that letter: `\d` a digit, `\s` a space, `\w` a word character, `\y` a word boundary, `\b` a backspace, `\B` a backslash, `\xhh`, `\uhhhh` and `\0oo` the character with that code, `\cX` the control character of `X`. The back references `\1` to `\9` and the word boundaries `\m` and `\M` are not supported.

SQL wildcards apply before regular expression escapes. Outside brackets, `\c_` matches the control character with code 14 and `\c%` matches zero or more copies of it. Inside brackets, `[\c_]` matches the control character with code 31.

<SqlLogicTest id="reference/sql/functions/pattern-matching/example_006" />

<DocCallout type="tip">

The regular-expression match operators `~`, `~*`, `!~` and `!~*` match any part of the string, as in PostgreSQL. They are described under [Test whether text matches a regex](#test-whether-text-matches-a-regex).

</DocCallout>

### `substring` with `SIMILAR`

`substring(string SIMILAR pattern ESCAPE escape)` returns the part of the string that two markers in the pattern enclose. A marker is the escape character followed by a double quote. The part of the pattern before the first marker matches as few characters as possible, and the part between the markers as many as possible. With one marker, everything after it is returned, and without a marker the whole string. The result is `NULL` when the pattern doesn't match the whole string.

<SqlLogicTest id="reference/sql/functions/pattern-matching/substring_similar" />

## Globbing

Glob patterns describe file names. In a glob pattern:

- `?` matches one character.
- `*` matches any run of characters, including none.
- `[...]` matches one character that is in the brackets, or in a range such as `[a-z]`.
- `!` as the first character inside the brackets matches one character that is *not* in them.

The [Wikipedia article on glob patterns](https://en.wikipedia.org/wiki/Glob_%28programming%29) has more background.

### `GLOB`

<RailroadDiagram source={RailroadSource} production="rrdiagram3" />

`string GLOB pattern` is `true` when the glob pattern matches the whole string. It is most often used to pick names of a given form, such as files with a given extension.

<SqlLogicTest id="reference/sql/functions/pattern-matching/example_007" />

Letter case matters inside brackets:

<SqlLogicTest id="reference/sql/functions/pattern-matching/example_008" />

A `!` excludes every character listed in the brackets:

<SqlLogicTest id="reference/sql/functions/pattern-matching/example_009" />

`string NOT GLOB pattern` is `true` when the pattern doesn't match. `NOT` before the whole expression does the same:

<SqlLogicTest id="reference/sql/functions/pattern-matching/example_010" />

The operator `~~~` does the same as the keyword `GLOB`:

| Keyword form | Operator |
| :----------- | :------- |
| `GLOB`       | `~~~`    |

<SqlLogicTest id="reference/sql/functions/pattern-matching/glob_operator" />

### Glob function to find filenames

The table function `glob` lists the files that match a glob pattern. Its one argument is the path to search, and the path may contain wildcards.

To list every file in the current directory:

<SqlLogicTest id="reference/sql/functions/pattern-matching/example_011" />

### Globbing semantics

`**` matches any number of folders, including none. With a `README.md` file in the current directory, this query finds it:

<SqlLogicTest id="reference/sql/functions/pattern-matching/example_012" />

`**/README.md` finds it too, along with every `README.md` in the folders below:

<SqlLogicTest id="reference/sql/functions/pattern-matching/example_013" />

A shell such as Bash, with its `globstar` option, finds the same files with the same pattern:

```batch
ls **/README.md
```

```text
README.md
```

`*` matches any part of a name, a leading dot included, so `*.md` also finds a hidden file such as `.notes.md`. Shells and Python's [`glob` module](https://docs.python.org/3/library/glob.html) skip such files.

## Regular expressions

The operators `LIKE`, `SIMILAR TO` and `GLOB` above also test text against a pattern. Regular expressions have these operators, which match any part of the text:

| Operator | Same as |
| :------- | :------ |
| `~`      | [`regexp_matches(string, regex)`](#regexp_matchesstring-pattern-options) |
| `!~`     | `NOT regexp_matches(string, regex)` |
| `~*`     | `regexp_matches(string, regex, 'i')` |
| `!~*`    | `NOT regexp_matches(string, regex, 'i')` |

[Regular expressions in SQL](#regular-expressions-in-sql) at the top of the page shows them at work.

### Regular expression functions {#functions}

| To | Use |
| --- | --- |
| Test whether text contains a match | [`~`, `~*`, `!~` and `!~*`](#test-whether-text-matches-a-regex), [`regexp_like`](#regexp_likestring-regex-options), [`regexp_matches`](#regexp_matchesstring-pattern-options) |
| Test whether the whole text matches | [`regexp_full_match`](#regexp_full_matchstring-regex-options) |
| Get the first match, or its groups | [`regexp_extract`](#regexp_extractstring-pattern-group--0-options), [`regexp_match`](#regexp_matchstring-regex), [`regexp_substr`](#regexp_substrstring-regex-start-n) |
| Get every match | [`regexp_extract_all`](#regexp_extract_allstring-regex-group--0-options) |
| Replace matches | [`regexp_replace`](#regexp_replacestring-pattern-replacement-options) |
| Split text at the matches | [`regexp_split_to_array`](#regexp_split_to_arraystring-regex-options), [`regexp_split_to_table`](#regexp_split_to_tablestring-regex-options) |
| Count or locate matches | [`regexp_count`](#regexp_countstring-regex-start), [`regexp_instr`](#regexp_instrstring-regex-start-n) |
| Use text in a pattern as it is | [`regexp_escape`](#escape-special-characters-in-a-regex) |

Many examples on this page use this table:

<SqlLogicTest id="reference/sql/functions/pattern-matching/messages" />

### Test whether text matches a regex

`text ~ pattern` is `true` when the pattern matches any part of the text. This query finds the messages that contain an order number:

<SqlLogicTest id="reference/sql/functions/pattern-matching/match_operator" />

| Operator | `true` when |
| --- | --- |
| `text ~ pattern` | the text contains a match |
| `text ~* pattern` | the text contains a match when letter case is ignored |
| `text !~ pattern` | the text contains no match |
| `text !~* pattern` | the text contains no match, even when letter case is ignored |

When the text or the pattern is `NULL`, the result is `NULL`. `WHERE` keeps only rows for which the condition is `true`, so the message without a body is missing here too:

<SqlLogicTest id="reference/sql/functions/pattern-matching/no_match_operator" />

`ANY` tests the text against every pattern in an array. The row is kept when one of them matches:

<SqlLogicTest id="reference/sql/functions/pattern-matching/several_patterns" />

The text must be of type `TEXT`. Cast other values first, as in `customer_id::TEXT ~ '^10'`.

#### Match the whole text

`^` matches the start of the text and `$` its end. A pattern with both matches only when nothing else is in the text:

<SqlLogicTest id="reference/sql/functions/pattern-matching/whole_value" />

#### `regexp_like(string, regex[, options])`

Returns `true` if the string contains a match, as `~` does. It also takes [options](#options-for-regular-expression-functions), such as `'i'` to ignore letter case:

<SqlLogicTest id="reference/sql/functions/pattern-matching/regexp_like" />

#### `regexp_matches(string, regex[, options])` {#regexp_matchesstring-pattern-options}

Returns `true` if the string contains a match, with the same result as `regexp_like`. A match in any part of the string is enough, while `SIMILAR TO` is `true` only for a match of the whole string. Use `^` and `$` to test the whole string:

<SqlLogicTest id="reference/sql/functions/pattern-matching/regexp_matches" />

In PostgreSQL, `regexp_matches` returns the matching text. For a test that works in both databases, use `~` or `regexp_like`.

#### `regexp_full_match(string, regex[, options])`

Returns `true` if the pattern matches the whole string. The pattern needs no `^` and `$`:

<SqlLogicTest id="reference/sql/functions/pattern-matching/regexp_full_match" />

<a id="using-regexp_extract"></a>

### Extract text with a regex

These functions return text that matches a pattern. A group is a part of the pattern in parentheses, such as the digits in `ORD-(\d+)`.

| Function | Returns | Without a match |
| --- | --- | --- |
| `regexp_extract` | The first match, or one of its groups | An empty string |
| `regexp_extract` with a list of names | The groups of the first match as a struct | A struct of empty strings |
| `regexp_extract_all` | Every match, or one group of every match, as an array | An empty array |
| `regexp_match` | The groups of the first match as an array | `NULL` |
| `regexp_substr` | The first match | `NULL` |

#### `regexp_extract(string, regex[, group][, options])` {#regexp_extractstring-pattern-group--0-options}

Returns the first match. With `group`, it returns one group of that match, where `1` is the first group in the pattern. The default `0` stands for the whole match:

<SqlLogicTest id="reference/sql/functions/pattern-matching/regexp_extract" />

The result is an empty string when nothing matches, when the group took no part in the match, and when the pattern has no such group. The option `'k'` returns the string itself when nothing matches:

<SqlLogicTest id="reference/sql/functions/pattern-matching/regexp_extract_keep" />

`group` is a constant from 0 to 9. Options can also follow the pattern directly, as in `regexp_extract(body, 'ord-\d+', 'i')`.

#### `regexp_extract(string, regex, name_list[, options])` {#regexp_extractstring-pattern-name_list-options}

Returns the groups of the first match as a [struct](../types/struct-and-row.md) whose fields have the names in the list:

<SqlLogicTest id="reference/sql/functions/pattern-matching/regexp_extract_names" />

[`unnest`](../select/unnest.md#unnesting-structs) turns the fields into columns:

<SqlLogicTest id="reference/sql/functions/pattern-matching/regexp_extract_columns" />

Every field is of type `TEXT`. When nothing matches, every field is an empty string. With fewer names than groups, the struct holds the first groups. More names than groups are an error:

<SqlLogicTest id="reference/sql/functions/pattern-matching/regexp_extract_names_error" />

The pattern and the names must be constants.

#### `regexp_extract_all(string, regex[, group[, options]])` {#regexp_extract_allstring-regex-group--0-options}

Returns an array with every match, or with one group of every match:

<SqlLogicTest id="reference/sql/functions/pattern-matching/regexp_extract_all" />

`unnest` returns the matches as rows:

<SqlLogicTest id="reference/sql/functions/pattern-matching/regexp_extract_all_rows" />

Each search starts where the last match ended, so matches don't overlap. A group that took no part in a match is `NULL`. A group number that the pattern doesn't have is an error when something matches.

Options come after the group, so pass the group too, as in `regexp_extract_all(body, 'ord-\d+', 0, 'i')`.

#### `regexp_extract_all(string, regex, name_list[, options])`

Returns the groups of every match as an array of structs:

<SqlLogicTest id="reference/sql/functions/pattern-matching/regexp_extract_all_names" />

#### `regexp_match(string, regex[, options])` {#regexp_matchstring-regex}

Returns the groups of the first match as a text array. If the pattern has no groups, the array holds the whole match. If nothing matches, the result is `NULL`:

<SqlLogicTest id="reference/sql/functions/pattern-matching/regexp_match" />

The option `'i'` ignores letter case, as in `regexp_match(body, 'ord-\d+', 'i')`. `NULL` as options gives `NULL`.

<a id="regexp_substrstring-regex-start"></a>

#### `regexp_substr(string, regex[, start[, n[, options[, group]]]])` {#regexp_substrstring-regex-start-n}

Returns the first match, or match number `n`, or `NULL` if there is none. `start` is the position of the character where the search begins, and `^` still matches only at the start of the string. Both count from `1`, and a smaller number is an error. [`substring(string FROM regex)`](text.md#substringstring-pattern) is similar, and returns the first group if the pattern has one:

<SqlLogicTest id="reference/sql/functions/pattern-matching/regexp_substr" />

With a `group`, the result is the text of that group in the match, or `NULL` if the group took no part in it. `0` stands for the whole match. The [options](#options-for-regular-expression-functions) come before it, and can be empty:

<SqlLogicTest id="reference/sql/functions/pattern-matching/regexp_substr_group" />

<a id="using-regexp_replace"></a>

### Replace text with a regex

`regexp_replace` replaces one match or all of them. The replacement can contain parts of the text that matched.

#### `regexp_replace(string, regex, replacement[, options])` {#regexp_replacestring-pattern-replacement-options}

Returns the string with the first match replaced. The option `'g'` replaces every match:

<SqlLogicTest id="reference/sql/functions/pattern-matching/regexp_replace" />

An empty replacement deletes the matches:

<SqlLogicTest id="reference/sql/functions/pattern-matching/regexp_replace_clean" />

A string without a match is returned as it is.

#### `regexp_replace(string, regex, replacement, start[, n[, options]])`

Looks for matches from the character at position `start` on, and replaces match number `n` of them, or every one if `n` is `0`. Without `n`, it replaces the first:

<SqlLogicTest id="reference/sql/functions/pattern-matching/regexp_replace_nth" />

#### Use groups in the replacement

These codes insert parts of the match into the replacement:

| Code | Inserts |
| --- | --- |
| `\1` to `\9` | The text of the group with that number |
| `\&` | The whole match |
| `\\` | A backslash |

<SqlLogicTest id="reference/sql/functions/pattern-matching/regexp_replace_groups" />

A group that took no part in the match inserts nothing, and so does a group that the pattern doesn't have. Any other backslash stays in the result, as in `\0`.

### Split text with a regex

Two functions split a string at every match. One returns an array and the other a row for each part.

#### `regexp_split_to_array(string, regex[, options])`

Returns the parts as an array:

<SqlLogicTest id="reference/sql/functions/pattern-matching/regexp_split_to_array" />

The function is also called `string_split_regex` and `str_split_regex`.

Some patterns also match an empty string, as `x*` does. Such a match doesn't split at the start of the string, at its end, or right after another match. So `regexp_split_to_array('axb', 'x*')` returns `{a,b}`.

#### `regexp_split_to_table(string, regex[, options])` {#regexp_split_to_tablestring-regex-options}

Returns one row for each part, with the same parts as `regexp_split_to_array`. In `FROM`, the function can read a column of the table before it. [`WITH ORDINALITY`](../select/unnest.md#keeping-track-of-list-entry-positions) adds the position of each part:

<SqlLogicTest id="reference/sql/functions/pattern-matching/regexp_split_to_table" />

The [options](#options-for-regular-expression-functions) are those of `regexp_split_to_array`, such as `'i'` to ignore letter case.

### Count and locate regex matches

`regexp_count` counts the matches in a string, and `regexp_instr` returns the position of a match:

<SqlLogicTest id="reference/sql/functions/pattern-matching/count_and_position" />

#### `regexp_count(string, regex[, start[, options]])` {#regexp_countstring-regex-start}

Returns the number of matches, which don't overlap. `start` works as in [`regexp_substr`](#regexp_substrstring-regex-start-n).

#### `regexp_instr(string, regex[, start[, n[, endoption[, options[, group]]]]])` {#regexp_instrstring-regex-start-n}

Returns the position of the first character of the match, or `0` if nothing matches. The first character of the string has the position `1`. `start`, `n` and `group` work as in [`regexp_substr`](#regexp_substrstring-regex-start-n). If `endoption` is `1` instead of `0`, the result is the position after the match:

<SqlLogicTest id="reference/sql/functions/pattern-matching/regexp_instr_end" />

### Regex options {#options-for-regular-expression-functions}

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

<SqlLogicTest id="reference/sql/functions/pattern-matching/options" />

When two letters contradict each other, the last one counts. Any other letter is an error, such as `Unrecognized Regex option x`. `NULL` as options is an error too.

Functions without an `options` argument, and the operators, read settings at the start of the pattern: `(?i)` ignores letter case, `(?s)` lets `.` match a line break, and `(?m)` lets `^` and `$` match the start and the end of each line.

#### Line breaks in a regex

Without options, `.` doesn't match a line break, and `^` and `$` match only the start and the end of the whole text:

<SqlLogicTest id="reference/sql/functions/pattern-matching/line_breaks" />

### Regular expression syntax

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

<SqlLogicTest id="reference/sql/functions/pattern-matching/syntax" />

Codes such as `\w` and `\b` know only ASCII characters, and so do classes such as `[[:alpha:]]`. `\w` doesn't match `é`, so use `\pL` for letters in any language. Ignoring letter case works for all letters: `'É' ~* 'é'` is `true`.

`*` and `+` take as much text as they can. A `?` after them makes them take as little as they can:

<SqlLogicTest id="reference/sql/functions/pattern-matching/greedy" />

In a plain constant such as `'\d'`, a backslash stands for itself. In an [escape string](../types/index.md#escape-string-literals), write it twice, as in `E'\\d'`.

#### Escape special characters in a regex

To match a character such as `.`, `$` or `(` itself, put a backslash before it. `regexp_escape` does this for a whole text, for example for one that a user typed:

<SqlLogicTest id="reference/sql/functions/pattern-matching/escape" />

#### Invalid patterns

A pattern with a mistake, or one that is too large, fails the query with the SQLSTATE `2201B`. The message names the mistake:

<SqlLogicTest id="reference/sql/functions/pattern-matching/invalid_pattern" />

When patterns come from a column, one invalid pattern fails the whole query. [`TRY`](../expressions/conditional.md#try) returns `NULL` for that row:

<SqlLogicTest id="reference/sql/functions/pattern-matching/invalid_pattern_try" />

### Differences from PostgreSQL regular expressions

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

<SqlLogicTest id="reference/sql/functions/pattern-matching/back_reference" />

In place of a lookahead, match the text that follows and return only the group before it:

<SqlLogicTest id="reference/sql/functions/pattern-matching/lookahead" />

The functions differ in their arguments and results:

- `regexp_matches` returns `true` or `false`. For the matching text, use [`regexp_match`](#regexp_matchstring-regex) or [`regexp_extract_all`](#regexp_extract_allstring-regex-group--0-options).
- Flags work only in the functions that have an `options` argument on this page. The letters are those of [Regex options](#options-for-regular-expression-functions).

<a id="using-regexp_matches"></a>

### Speed of regex filters

A filter with `~` or `regexp_matches` is as fast as one with `LIKE` when the pattern is a constant and consists of plain text. It can have `^` at the start and `$` at the end. It can also contain `.` and `.*` when they match line breaks, with `(?s)` or the option `'s'`:

| Fast pattern | `LIKE` pattern with the same result |
| --- | --- |
| `'shipped'` | `'%shipped%'` |
| `'^Order'` | `'Order%'` |
| `'shipped$'` | `'%shipped'` |
| `'(?s)ORD.1042'` | `'%ORD_1042%'` |
| `'(?s)^Order.*shipped'` | `'Order%shipped%'` |

A filter that ignores letter case, with `~*`, `(?i)` or the option `'i'`, is slower than `LIKE`.

On a large table, an [inverted index with `generate_wildcard_ngrams`](search/tokenizers/generate-wildcard-ngrams.md#searching) makes filters with `~`, `~*` and `regexp_matches` faster.

### Limits of regular expressions {#limitations}

- A replacement can insert the groups `\1` to `\9`. In `\10`, the `0` is plain text after group 1.
- `regexp_extract` returns the groups 1 to 9 by number. For later groups, use a list of names, `regexp_match` or `regexp_extract_all`.
- A pattern can name a group, as in `(?P<year>\d{4})`, but the functions and replacements find groups only by their number.
- A count in braces is at most 1000, as in `a{1000}`.
