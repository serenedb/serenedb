---
redirect_from:
    - /docs/sql/functions/text
title: "Text Functions: edit, compare and format strings"
sidebar_label: Text Functions
description: "Edit strings with substring, replace and split_part, and compare them by Levenshtein or Jaro-Winkler similarity. Format values with format and printf."
split: headings
sidebar_position: 3
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";

<!-- markdownlint-disable MD001 -->

## Text Functions and Operators

This section describes functions and operators for examining and manipulating [`STRING` values](../types/text.md).

<!-- markdownlint-disable MD056 -->

| Function                                                                                                                | Description                                                                                                                                                                                                                                                                                                                                                                         |
| :---------------------------------------------------------------------------------------------------------------------- | :---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [`string[index]`](#stringindex)                                                                                         | Extracts a single character using a (1-based) `index`.                                                                                                                                                                                                                                                                                                                              |
| [`string[begin:end]`](#stringbeginend)                                                                                  | Extracts a string using [slice conventions](./lists-and-arrays.md#slicing) similar to Python. Missing `begin` or `end` arguments are interpreted as the beginning or end of the list respectively. Negative values are accepted.                                                                                                                                              |
| [`string LIKE target`](#string-like-target)                                                                             | Returns `true` if the `string` matches the like specifier (see [Pattern Matching](./pattern-matching.md)).                                                                                                                                                                                                                                                  |
| [`string SIMILAR TO regex`](#string-similar-to-regex)                                                                   | Returns `true` if the `string` matches the `regex` (see [Pattern Matching](./pattern-matching.md)).                                                                                                                                                                                                                                                         |
| [`string ^@ search_string`](#starts_withstring-search_string)                                                           | Alias for `starts_with`.                                                                                                                                                                                                                                                                                                                                                            |
| <a href="#arg1--arg2"><code>arg1 &#124;&#124; arg2</code></a>                                                           | Concatenates two strings, lists, or blobs. A `NULL` string or blob makes the result `NULL`; a `NULL` list counts as an empty one, so a list result is `NULL` only when every input is `NULL`. See also [`concat(arg1, arg2, ...)`](./text.md#concatvalue-) and [`list_concat(list1, list2, ...)`](./lists-and-arrays.md#list_concatlist_1--list_n).                                                                                                                        |
| [`array_extract(string, index)`](#array_extractstring-index)                                                            | Extracts a single character from a `string` using a (1-based) `index`.                                                                                                                                                                                                                                                                                                              |
| [`array_slice(list, begin, end)`](#array_slicelist-begin-end)                                                           | Extracts a sublist or substring using [slice conventions](./lists-and-arrays.md#slicing). Negative values are accepted.                                                                                                                                                                                                                                                       |
| [`ascii(string)`](#asciistring)                                                                                         | Returns an integer that represents the Unicode code point of the first character of the `string`.                                                                                                                                                                                                                                                                                   |
| [`bar(x, min, max[, width])`](#barx-min-max-width)                                                                      | Draws a band whose width is proportional to (`x - min`) and equal to `width` characters when `x` = `max`. `width` defaults to 80.                                                                                                                                                                                                                                                   |
| [`base64(blob)`](#to_base64blob)                                                                                        | Alias for `to_base64`.                                                                                                                                                                                                                                                                                                                                                              |
| [`bin(string)`](#binstring)                                                                                             | Converts the `string` to binary representation.                                                                                                                                                                                                                                                                                                                                     |
| [`bit_length(string)`](#bit_lengthstring)                                                                               | Number of bits in a `string`.                                                                                                                                                                                                                                                                                                                                                       |
| [`char_length(string)`](#lengthstring)                                                                                  | Alias for `length`.                                                                                                                                                                                                                                                                                                                                                                 |
| [`character_length(string)`](#lengthstring)                                                                             | Alias for `length`.                                                                                                                                                                                                                                                                                                                                                                 |
| [`chr(code_point)`](#chrcode_point)                                                                                     | Returns a character which is corresponding the ASCII code value or Unicode code point.                                                                                                                                                                                                                                                                                              |
| [`concat(value, ...)`](#concatvalue-)                                                                                   | Concatenates multiple strings or lists. `NULL` inputs are skipped. See also <a href="#arg1--arg2">operator <code>&#124;&#124;</code></a>.                                                                                                                                                                                                                                           |
| [`concat_ws(separator, string, ...)`](#concat_wsseparator-string-)                                                      | Concatenates many strings, separated by `separator`. `NULL` inputs are skipped.                                                                                                                                                                                                                                                                                                     |
| [`contains(string, search_string)`](#containsstring-search_string)                                                      | Returns `true` if `search_string` is found within `string`.                                                                                                                                                                                                                                    |
| [`ends_with(string, search_string)`](#suffixstring-search_string)                                                       | Alias for `suffix`.                                                                                                                                                                                                                                                                                                                                                                 |
| [`format(format, ...)`](#formatformat-)                                                                                 | Formats a string using PostgreSQL [`format`](#format-syntax) specifiers (`%s`, `%I`, `%L`).                                                                                                                                                                                                                                                                                          |
| [`formatReadableDecimalSize(integer)`](#formatreadabledecimalsizeinteger)                                               | Converts `integer` to a human-readable representation using units based on powers of 10 (KB, MB, GB, etc.).                                                                                                                                                                                                                                                                         |
| [`format_bytes(integer)`](#format_bytesinteger)                                                                         | Converts `integer` to a human-readable representation using units based on powers of 2 (KiB, MiB, GiB, etc.).                                                                                                                                                                                                                                                                       |
| [`from_base64(string)`](#from_base64string)                                                                             | Converts a base64 encoded `string` to a character string (`BLOB`).                                                                                                                                                                                                                                                                                                                  |
| [`from_binary(value)`](#unbinvalue)                                                                                     | Alias for `unbin`.                                                                                                                                                                                                                                                                                                                                                                  |
| [`from_hex(value)`](#unhexvalue)                                                                                        | Alias for `unhex`.                                                                                                                                                                                                                                                                                                                                                                  |
| [`greatest(arg1, ...)`](#greatestarg1-)                                                                                 | Returns the largest value in lexicographical order, or in the order of a [collation](../expressions/collations.md) if one is set. Without a collation, lowercase characters are considered larger than uppercase characters.                                                                                                                                           |
| [`hash(value, ...)`](#hashvalue-)                                                                                       | Returns a `UBIGINT` with the hash of the `value`. Note that this is not a cryptographic hash.                                                                                                                                                                                                                                                                                       |
| [`hex(string)`](#hexstring)                                                                                             | Converts the `string` to hexadecimal representation.                                                                                                                                                                                                                                                                                                                                |
| [`hive_partition_component(name, value)`](#hive_partition_componentname-value)                                          | Returns the name of the directory that a Hive partition is stored in, such as `year=2026`.                                                                                                                                                                                                                                                                                          |
| [`ilike_escape(string, like_specifier, escape_character)`](#ilike_escapestring-like_specifier-escape_character)         | Returns `true` if the `string` matches the `like_specifier` (see [Pattern Matching](./pattern-matching.md)) using case-insensitive matching. `escape_character` is used to search for wildcard characters in the `string`.                                                                                                                                  |
| [`initcap(string)`](#initcapstring)                                                                                     | Converts the first letter of each word in `string` to upper case and the other letters to lower case.                                                                                                                                                                                                                                                                               |
| [`instr(string, search_string)`](#instrstring-search_string)                                                            | Returns location of first occurrence of `search_string` in `string`, counting from 1. Returns 0 if no match found.                                                                                                                                                                                                                                                                  |
| [`lcase(string)`](#lowerstring)                                                                                         | Alias for `lower`.                                                                                                                                                                                                                                                                                                                                                                  |
| [`least(arg1, ...)`](#leastarg1-)                                                                                       | Returns the smallest value in lexicographical order, or in the order of a [collation](../expressions/collations.md) if one is set. Without a collation, uppercase characters are considered smaller than lowercase characters.                                                                                                                                         |
| [`left(string, count)`](#leftstring-count)                                                                              | Extracts the left-most count characters.                                                                                                                                                                                                                                                                                                                                            |
| [`left_grapheme(string, count)`](#left_graphemestring-count)                                                            | Extracts the left-most count grapheme clusters.                                                                                                                                                                                                                                                                                                                                     |
| [`len(string)`](#lengthstring)                                                                                          | Alias for `length`.                                                                                                                                                                                                                                                                                                                                                                 |
| [`length(string)`](#lengthstring)                                                                                       | Number of characters in `string`.                                                                                                                                                                                                                                                                                                                                                   |
| [`length_grapheme(string)`](#length_graphemestring)                                                                     | Number of grapheme clusters in `string`.                                                                                                                                                                                                                                                                                                                                            |
| [`like_escape(string, like_specifier, escape_character)`](#like_escapestring-like_specifier-escape_character)           | Returns `true` if the `string` matches the `like_specifier` (see [Pattern Matching](./pattern-matching.md)) using case-sensitive matching. `escape_character` is used to search for wildcard characters in the `string`.                                                                                                                                    |
| [`lower(string)`](#lowerstring)                                                                                         | Converts `string` to lower case.                                                                                                                                                                                                                                                                                                                                                    |
| [`lpad(string, count, character)`](#lpadstring-count-character)                                                         | Pads the `string` with the `character` on the left until it has `count` characters. Truncates the `string` on the right if it has more than `count` characters.                                                                                                                                                                                                                     |
| [`ltrim(string[, characters])`](#ltrimstring-characters)                                                                | Removes any occurrences of any of the `characters` from the left side of the `string`. `characters` defaults to `space`.                                                                                                                                                                                                                                                            |
| [`md5(string)`](#md5string)                                                                                             | Returns the MD5 hash of the `string` as a `VARCHAR`.                                                                                                                                                                                                                                                                                                                                |
| [`md5_number(string)`](#md5_numberstring)                                                                               | Returns the MD5 hash of the `string` as a `UHUGEINT`.                                                                                                                                                                                                                                                                                                                               |
| [`md5_number_lower(string)`](#md5_number_lowerstring)                                                                   | Returns the lower 64-bit segment of the MD5 hash of the `string` as a `UBIGINT`.                                                                                                                                                                                                                                                                                                    |
| [`md5_number_upper(string)`](#md5_number_upperstring)                                                                   | Returns the upper 64-bit segment of the MD5 hash of the `string` as a `UBIGINT`.                                                                                                                                                                                                                                                                                                    |
| [`nfc_normalize(string)`](#nfc_normalizestring)                                                                         | Converts `string` to Unicode NFC normalized string. Useful for comparisons and ordering if text data is mixed between NFC normalized and not.                                                                                                                                                                                                                                       |
| [`not_ilike_escape(string, like_specifier, escape_character)`](#not_ilike_escapestring-like_specifier-escape_character) | Returns `false` if the `string` matches the `like_specifier` (see [Pattern Matching](./pattern-matching.md)) using case-insensitive matching. `escape_character` is used to search for wildcard characters in the `string`.                                                                                                                                 |
| [`not_like_escape(string, like_specifier, escape_character)`](#not_like_escapestring-like_specifier-escape_character)   | Returns `false` if the `string` matches the `like_specifier` (see [Pattern Matching](./pattern-matching.md)) using case-sensitive matching. `escape_character` is used to search for wildcard characters in the `string`.                                                                                                                                   |
| [`octet_length(string)`](#strlenstring)                                                                                 | Alias for `strlen`.                                                                                                                                                                                                                                                                                                                                                                 |
| [`ord(string)`](#unicodestring)                                                                                         | Alias for `unicode`.                                                                                                                                                                                                                                                                                                                                                                |
| [`overlay(string PLACING replacement FROM start [FOR count])`](#overlaystring-placing-replacement-from-start-for-count) | Replaces `count` characters of `string`, starting from character `start`, with `replacement`. `count` defaults to the length of `replacement`.                                                                                                                                                                                                                                      |
| [`parse_dirname(path[, separator])`](#parse_dirnamepath-separator)                                                      | Returns the top-level directory name from the given `path`. `separator` options: `system`, `both_slash` (default), `forward_slash`, `backslash`.                                                                                                                                                                                                                                    |
| [`parse_dirpath(path[, separator])`](#parse_dirpathpath-separator)                                                      | Returns the head of the `path` (the pathname until the last slash) similarly to Python's [`os.path.dirname`](https://docs.python.org/3.7/library/os.path.html#os.path.dirname). `separator` options: `system`, `both_slash` (default), `forward_slash`, `backslash`.                                                                                                                |
| [`parse_filename(string[, trim_extension][, separator])`](#parse_filenamestring-trim_extension-separator)               | Returns the last component of the `path` similarly to Python's [`os.path.basename`](https://docs.python.org/3.7/library/os.path.html#os.path.basename) function. If `trim_extension` is `true`, the file extension will be removed (defaults to `false`). `separator` options: `system`, `both_slash` (default), `forward_slash`, `backslash`.                                      |
| [`parse_path(path[, separator])`](#parse_pathpath-separator)                                                            | Returns a list of the components (directories and filename) in the `path` similarly to Python's [`pathlib.parts`](https://docs.python.org/3/library/pathlib.html#pathlib.PurePath.parts) function. `separator` options: `system`, `both_slash` (default), `forward_slash`, `backslash`.                                                                                             |
| [`path_join(path, ...)`](#path_joinpath-)                                                                               | Joins the parts of a path with `/` and resolves `.` and `..` in the result.                                                                                                                                                                                                                                                                                                         |
| [`position(search_string IN string)`](#positionsearch_string-in-string)                                                 | Return location of first occurrence of `search_string` in `string`, counting from 1. Returns 0 if no match found.                                                                                                                                                                                                                                                                   |
| [`position(string, search_string)`](#instrstring-search_string)                                                         | Alias for `instr`.                                                                                                                                                                                                                                                                                                                                                                  |
| [`prefix(string, search_string)`](#prefixstring-search_string)                                                          | Returns `true` if `string` starts with `search_string`.                                                                                                                                                                                                                                                                                                                             |
| [`printf(format, ...)`](#printfformat-)                                                                                 | Formats a `string` using [printf syntax](#printf-syntax).                                                                                                                                                                                                                                                                                                                           |
| [`quote_ident(string)`](#quote_identstring)                                                                             | Returns `string` as an SQL identifier, in double quotes if it needs them.                                                                                                                                                                                                                                                                                                           |
| [`quote_literal(value)`](#quote_literalvalue)                                                                           | Returns `value` as an SQL string literal in single quotes, or `NULL` if `value` is `NULL`.                                                                                                                                                                                                                                                                                          |
| [`quote_nullable(value)`](#quote_nullablevalue)                                                                         | Returns `value` as an SQL string literal in single quotes, or the text `NULL` if `value` is `NULL`.                                                                                                                                                                                                                                                                                 |
| [`read_text(source)`](#read_textsource)                                                                                 | A table function that returns a row for each file of `source` (a filename, a list of filenames, or a glob pattern), with its content as a `VARCHAR`. The file content is first validated to be valid UTF-8. If `read_text` attempts to read a file with invalid UTF-8 an error is thrown suggesting to use `read_blob` instead. See the [`read_text` guide](../../../data/index.md#read_text) for more details. |
| [`regexp_escape(string)`](#regexp_escapestring)                                                                         | Escapes special patterns to turn `string` into a regular expression similarly to Python's [`re.escape` function](https://docs.python.org/3/library/re.html#re.escape).                                                                                                                                                                                                              |
| [`regexp_extract(string, regex[, group][, options])`](#regexp_extractstring-regex-group-options)                        | If `string` contains the `regex` pattern, returns the capturing group specified by optional parameter `group`; otherwise, returns the empty string. The `group` must be a constant value. If no `group` is given, it defaults to 0. A set of optional [regex `options`](./pattern-matching.md#options-for-regular-expression-functions) can be set.            |
| [`regexp_extract(string, regex, name_list[, options])`](#regexp_extractstring-regex-name_list-options)                  | If `string` contains the `regex` pattern, returns the capturing groups as a struct with corresponding names from `name_list`; otherwise, returns a struct with the same keys and empty strings as values. A set of optional [regex `options`](./pattern-matching.md#options-for-regular-expression-functions) can be set.                                      |
| [`regexp_extract_all(string, regex[, group[, options]])`](#regexp_extract_allstring-regex-group-options)                | Finds non-overlapping occurrences of the `regex` in the `string` and returns the corresponding values of the capturing `group`. A set of optional [regex `options`](./pattern-matching.md#options-for-regular-expression-functions) can be set.                                                                                                                |
| [`regexp_extract_all(string, regex, name_list[, options])`](#regexp_extract_allstring-regex-name_list-options)          | Finds non-overlapping occurrences of `regex` in `string` and returns the capturing groups as a list of structs with corresponding names from `name_list`. A set of optional [regex `options`](./pattern-matching.md#options-for-regular-expression-functions) can be set.                                                                                      |
| [`regexp_full_match(string, regex[, options])`](#regexp_full_matchstring-regex-options)                                 | Returns `true` if the entire `string` matches the `regex`. A set of optional [regex `options`](./pattern-matching.md#options-for-regular-expression-functions) can be set.                                                                                                                                                                                     |
| [`regexp_like(string, regex[, options])`](#regexp_matchesstring-regex-options)                                          | Alias for `regexp_matches`.                                                                                                                                                                                                                                                                                                                                                         |
| [`regexp_match(string, regex)`](#regexp_matchstring-regex)                                                              | Returns the capturing groups of the first match of `regex` in `string` as a list, or the whole match if `regex` has no capturing group. Returns `NULL` if nothing matches.                                                                                                                                                                                                          |
| [`regexp_matches(string, regex[, options])`](#regexp_matchesstring-regex-options)                                       | Returns `true` if `string` contains the `regex`, `false` otherwise. A set of optional [regex `options`](./pattern-matching.md#options-for-regular-expression-functions) can be set.                                                                                                                                                                            |
| [`regexp_replace(string, regex, replacement[, options])`](#regexp_replacestring-regex-replacement-options)              | If `string` contains the `regex`, replaces the matching part with `replacement`. A set of optional [regex `options`](./pattern-matching.md#options-for-regular-expression-functions) can be set.                                                                                                                                                               |
| [`regexp_split_to_array(string, regex[, options])`](#string_split_regexstring-regex-options)                            | Alias for `string_split_regex`.                                                                                                                                                                                                                                                                                                                                                     |
| [`regexp_split_to_table(string, regex)`](#regexp_split_to_tablestring-regex)                                            | Splits the `string` along the `regex` and returns a row for each part.                                                                                                                                                                                                                                                                                                              |
| [`repeat(string, count)`](#repeatstring-count)                                                                          | Repeats the `string` `count` number of times.                                                                                                                                                                                                                                                                                                                                       |
| [`replace(string, source, target)`](#replacestring-source-target)                                                       | Replaces any occurrences of the `source` with `target` in `string`.                                                                                                                                                                                                                                                                                                                 |
| [`reverse(string)`](#reversestring)                                                                                     | Reverses the `string`.                                                                                                                                                                                                                                                                                                                                                              |
| [`right(string, count)`](#rightstring-count)                                                                            | Extract the right-most `count` characters.                                                                                                                                                                                                                                                                                                                                          |
| [`right_grapheme(string, count)`](#right_graphemestring-count)                                                          | Extracts the right-most `count` grapheme clusters.                                                                                                                                                                                                                                                                                                                                  |
| [`rpad(string, count, character)`](#rpadstring-count-character)                                                         | Pads the `string` with the `character` on the right until it has `count` characters. Truncates the `string` on the right if it has more than `count` characters.                                                                                                                                                                                                                    |
| [`rtrim(string[, characters])`](#rtrimstring-characters)                                                                | Removes any occurrences of any of the `characters` from the right side of the `string`. `characters` defaults to `space`.                                                                                                                                                                                                                                                           |
| [`sha1(value)`](#sha1value)                                                                                             | Returns a `VARCHAR` with the SHA-1 hash of the `value`.                                                                                                                                                                                                                                                                                                                             |
| [`sha256(value)`](#sha256value)                                                                                         | Returns a `VARCHAR` with the SHA-256 hash of the `value`.                                                                                                                                                                                                                                                                                                                           |
| [`split(string, separator)`](#string_splitstring-separator)                                                             | Alias for `string_split`.                                                                                                                                                                                                                                                                                                                                                           |
| [`split_part(string, separator, index)`](#split_partstring-separator-index)                                             | Splits the `string` along the `separator` and returns the data at the (1-based) `index` of the list. A negative `index` counts from the end. If the `index` is outside the bounds of the list, return an empty string (to match PostgreSQL's behavior).                                                                                                                             |
| [`starts_with(string, search_string)`](#starts_withstring-search_string)                                                | Returns `true` if `string` begins with `search_string`.                                                                                                                                                                                                                                                                                                                             |
| [`str_split(string, separator)`](#string_splitstring-separator)                                                         | Alias for `string_split`.                                                                                                                                                                                                                                                                                                                                                           |
| [`str_split_regex(string, regex[, options])`](#string_split_regexstring-regex-options)                                  | Alias for `string_split_regex`.                                                                                                                                                                                                                                                                                                                                                     |
| [`string_split(string, separator)`](#string_splitstring-separator)                                                      | Splits the `string` along the `separator`.                                                                                                                                                                                                                                                                                                                                          |
| [`string_split_regex(string, regex[, options])`](#string_split_regexstring-regex-options)                               | Splits the `string` along the `regex`. A set of optional [regex `options`](./pattern-matching.md#options-for-regular-expression-functions) can be set.                                                                                                                                                                                                         |
| [`string_to_array(string, separator)`](#string_splitstring-separator)                                                   | Alias for `string_split`.                                                                                                                                                                                                                                                                                                                                                           |
| [`string_to_array(string, separator, null_string)`](#string_to_arraystring-separator-null_string)                       | Splits the `string` along the `separator` and returns `NULL` for each part that equals `null_string`.                                                                                                                                                                                                                                                                               |
| [`strip_accents(string)`](#strip_accentsstring)                                                                         | Strips accents from `string`.                                                                                                                                                                                                                                                                                                                                                       |
| [`strlen(string)`](#strlenstring)                                                                                       | Number of bytes in `string`.                                                                                                                                                                                                                                                                                                                                                        |
| [`strpos(string, search_string)`](#instrstring-search_string)                                                           | Alias for `instr`.                                                                                                                                                                                                                                                                                                                                                                  |
| [`substr(string, start[, length])`](#substringstring-start-length)                                                      | Same as `substring` with a `start` position.                                                                                                                                                                                                                                                                                                                                        |
| [`substring(string, start[, length])`](#substringstring-start-length)                                                   | Extracts substring starting from character `start` up to the end of the string. If optional argument `length` is set, extracts a substring of `length` characters instead. Note that a `start` value of `1` refers to the first character of the `string`.                                                                                                                          |
| [`substring(string, pattern)`](#substringstring-pattern)                                                                | Returns the part of `string` that the first capturing group of the regular expression `pattern` matches, or the whole match when it has none; `NULL` when nothing matches.                                                                                                                                                                                                          |
| [`substring_grapheme(string, start[, length])`](#substring_graphemestring-start-length)                                 | Extracts substring starting from grapheme clusters `start` up to the end of the string. If optional argument `length` is set, extracts a substring of `length` grapheme clusters instead. Note that a `start` value of `1` refers to the `first` character of the `string`.                                                                                                         |
| [`suffix(string, search_string)`](#suffixstring-search_string)                                                          | Returns `true` if `string` ends with `search_string`. Note that [collations](../expressions/collations.md) are not supported.                                                                                                                                                                                                                                          |
| [`to_base(number, radix[, min_length])`](#to_basenumber-radix-min_length)                                               | Converts `number` to a string in the given base `radix`, optionally padding with leading zeros to `min_length`.                                                                                                                                                                                                                                                                     |
| [`to_base64(blob)`](#to_base64blob)                                                                                     | Converts a `blob` to a base64 encoded string.                                                                                                                                                                                                                                                                                                                                       |
| [`to_binary(string)`](#binstring)                                                                                       | Alias for `bin`.                                                                                                                                                                                                                                                                                                                                                                    |
| [`to_hex(string)`](#hexstring)                                                                                          | Alias for `hex`.                                                                                                                                                                                                                                                                                                                                                                    |
| [`translate(string, from, to)`](#translatestring-from-to)                                                               | Replaces each character in `string` that matches a character in the `from` set with the corresponding character in the `to` set. If `from` is longer than `to`, occurrences of the extra characters in `from` are deleted.                                                                                                                                                          |
| [`trim(string[, characters])`](#trimstring-characters)                                                                  | Removes any occurrences of any of the `characters` from either side of the `string`. `characters` defaults to `space`.                                                                                                                                                                                                                                                              |
| [`ucase(string)`](#upperstring)                                                                                         | Alias for `upper`.                                                                                                                                                                                                                                                                                                                                                                  |
| [`unbin(value)`](#unbinvalue)                                                                                           | Converts a `value` from binary representation to a blob.                                                                                                                                                                                                                                                                                                                            |
| [`unhex(value)`](#unhexvalue)                                                                                           | Converts a `value` from hexadecimal representation to a blob.                                                                                                                                                                                                                                                                                                                       |
| [`unicode(string)`](#unicodestring)                                                                                     | Returns an `INTEGER` representing the `unicode` codepoint of the first character in the `string`.                                                                                                                                                                                                                                                                                   |
| [`upper(string)`](#upperstring)                                                                                         | Converts `string` to upper case.                                                                                                                                                                                                                                                                                                                                                    |
| [`url_decode(string)`](#url_decodestring)                                                                               | Decodes a URL from a representation using [Percent-Encoding](https://datatracker.ietf.org/doc/html/rfc3986#section-2.1).                                                                                                                                                                                                                                                            |
| [`url_encode(string)`](#url_encodestring)                                                                               | Encodes a URL to a representation using [Percent-Encoding](https://datatracker.ietf.org/doc/html/rfc3986#section-2.1).                                                                                                                                                                                                                                                              |

<!-- markdownlint-enable MD056 -->

#### `string[index]`

Extracts a single character using a (1-based) `index`. Alias: `array_extract`.

<SqlLogicTest id="reference/sql/functions/text/string_index" />

#### `string[begin:end]`

Extracts a string using [slice conventions](./lists-and-arrays.md#slicing) similar to Python. Missing `begin` or `end` arguments are interpreted as the beginning or end of the list respectively. Negative values are accepted. Alias: `array_slice`.

<SqlLogicTest id="reference/sql/functions/text/string_begin_end" />

#### `string LIKE target`

Returns `true` if the `string` matches the like specifier (see [Pattern Matching](./pattern-matching.md)).

<SqlLogicTest id="reference/sql/functions/text/string_like_target" />

#### `string SIMILAR TO regex`

Returns `true` if the `string` matches the `regex` (see [Pattern Matching](./pattern-matching.md)). Alias: `regexp_full_match`.

<SqlLogicTest id="reference/sql/functions/text/string_similar_to_regex" />

#### `arg1 || arg2`

Concatenates two strings, lists, or blobs. A `NULL` string or blob makes the result `NULL`; a `NULL` list counts as an empty one, so a list result is `NULL` only when every input is `NULL`. See also [`concat(arg1, arg2, ...)`](./text.md#concatvalue-) and [`list_concat(list1, list2, ...)`](./lists-and-arrays.md#list_concatlist_1--list_n).

<SqlLogicTest id="reference/sql/functions/text/string_concat_op" />

#### `array_extract(string, index)`

Extracts a single character from a `string` using a (1-based) `index`.

<SqlLogicTest id="reference/sql/functions/text/array_extract" />

#### `array_slice(list, begin, end)`

Extracts a sublist or substring using [slice conventions](./lists-and-arrays.md#slicing). Negative values are accepted. Alias: `list_slice`.

<SqlLogicTest id="reference/sql/functions/text/array_slice" />

#### `ascii(string)`

Returns an integer that represents the Unicode code point of the first character of the `string`.

<SqlLogicTest id="reference/sql/functions/text/ascii" />

#### `bar(x, min, max[, width])`

Draws a band whose width is proportional to (`x - min`) and equal to `width` characters when `x` = `max`. `width` defaults to 80.

<SqlLogicTest id="reference/sql/functions/text/bar" />

#### `bin(string)`

Converts the `string` to binary representation. Alias: `to_binary`.

<SqlLogicTest id="reference/sql/functions/text/bin" />

#### `bit_length(string)`

Number of bits in a `string`.

<SqlLogicTest id="reference/sql/functions/text/bit_length" />

#### `chr(code_point)`

Returns a character which is corresponding the ASCII code value or Unicode code point.

<SqlLogicTest id="reference/sql/functions/text/chr" />

#### `concat(value, ...)`

Concatenates multiple strings or lists. `NULL` inputs are skipped. See also <a href="#arg1--arg2">operator <code>&#124;&#124;</code></a>.

<SqlLogicTest id="reference/sql/functions/text/concat" />

#### `concat_ws(separator, string, ...)`

Concatenates many strings, separated by `separator`. `NULL` inputs are skipped.

<SqlLogicTest id="reference/sql/functions/text/concat_ws" />

#### `contains(string, search_string)`

Returns `true` if `search_string` is found within `string`.

<SqlLogicTest id="reference/sql/functions/text/contains" />

#### `format(format, ...)`

Formats a string using PostgreSQL-style [`format`](#format-syntax) specifiers (`%s`, `%I`, `%L`, `%%`).

<SqlLogicTest id="reference/sql/functions/text/format" />

#### `formatReadableDecimalSize(integer)`

Converts `integer` to a human-readable representation using units based on powers of 10 (KB, MB, GB, etc.).

<SqlLogicTest id="reference/sql/functions/text/formatreadabledecimalsize" />

#### `format_bytes(integer)`

Converts `integer` to a human-readable representation using units based on powers of 2 (KiB, MiB, GiB, etc.). Alias: `formatReadableSize`.

<SqlLogicTest id="reference/sql/functions/text/format_bytes" />

#### `from_base64(string)`

Converts a base64 encoded `string` to a character string (`BLOB`).

<SqlLogicTest id="reference/sql/functions/text/from_base64" />

#### `greatest(arg1, ...)`

Returns the largest value in lexicographical order, or in the order of a [collation](../expressions/collations.md) if one is set. Without a collation, lowercase characters are considered larger than uppercase characters.

<SqlLogicTest id="reference/sql/functions/text/greatest" />

#### `hash(value, ...)`

Returns a `UBIGINT` with the hash of the `value`. Note that this is not a cryptographic hash.

<SqlLogicTest id="reference/sql/functions/text/hash" />

#### `hex(string)`

Converts the `string` to hexadecimal representation. Alias: `to_hex`.

<SqlLogicTest id="reference/sql/functions/text/hex" />

#### `hive_partition_component(name, value)`

Returns the name of the directory that a [Hive partition](../../../data/partitioned-files.md) is stored in, for the partition column `name` and its `value`: `hive_partition_component('year', 2026)` is `year=2026`. The name and the value are encoded as by [`url_encode`](#url_encodestring), and a `NULL` value becomes `__HIVE_DEFAULT_PARTITION__`.

#### `ilike_escape(string, like_specifier, escape_character)`

Returns `true` if the `string` matches the `like_specifier` (see [Pattern Matching](./pattern-matching.md)) using case-insensitive matching. `escape_character` is used to search for wildcard characters in the `string`.

<SqlLogicTest id="reference/sql/functions/text/ilike_escape" />

#### `initcap(string)`

Converts the first letter of each word in `string` to upper case and the other letters to lower case: `initcap('hello WORLD')` is `Hello World`.

#### `instr(string, search_string)`

Returns location of first occurrence of `search_string` in `string`, counting from 1. Returns 0 if no match found. Aliases: `position`, `strpos`.

<SqlLogicTest id="reference/sql/functions/text/instr" />

#### `least(arg1, ...)`

Returns the smallest value in lexicographical order, or in the order of a [collation](../expressions/collations.md) if one is set. Without a collation, uppercase characters are considered smaller than lowercase characters.

<SqlLogicTest id="reference/sql/functions/text/least" />

#### `left(string, count)`

Extracts the left-most count characters.

<SqlLogicTest id="reference/sql/functions/text/left" />

#### `left_grapheme(string, count)`

Extracts the left-most count grapheme clusters.

<SqlLogicTest id="reference/sql/functions/text/left_grapheme" />

#### `length(string)`

Number of characters in `string`. Aliases: `char_length`, `character_length`, `len`.

<SqlLogicTest id="reference/sql/functions/text/length" />

#### `length_grapheme(string)`

Number of grapheme clusters in `string`.

<SqlLogicTest id="reference/sql/functions/text/length_grapheme" />

#### `like_escape(string, like_specifier, escape_character)`

Returns `true` if the `string` matches the `like_specifier` (see [Pattern Matching](./pattern-matching.md)) using case-sensitive matching. `escape_character` is used to search for wildcard characters in the `string`.

<SqlLogicTest id="reference/sql/functions/text/like_escape" />

#### `lower(string)`

Converts `string` to lower case. Alias: `lcase`.

<SqlLogicTest id="reference/sql/functions/text/lower" />

#### `lpad(string, count, character)`

Pads the `string` with the `character` on the left until it has `count` characters. Truncates the `string` on the right if it has more than `count` characters.

<SqlLogicTest id="reference/sql/functions/text/lpad" />

#### `ltrim(string[, characters])`

Removes any occurrences of any of the `characters` from the left side of the `string`. `characters` defaults to `space`.

<SqlLogicTest id="reference/sql/functions/text/ltrim" />

#### `md5(string)`

Returns the MD5 hash of the `string` as a `VARCHAR`.

<SqlLogicTest id="reference/sql/functions/text/md5" />

#### `md5_number(string)`

Returns the MD5 hash of the `string` as a `UHUGEINT`.

<SqlLogicTest id="reference/sql/functions/text/md5_number" />

#### `md5_number_lower(string)`

Returns the lower 64-bit segment of the MD5 hash of the `string` as a `UBIGINT`.

<SqlLogicTest id="reference/sql/functions/text/md5_number_lower" />

#### `md5_number_upper(string)`

Returns the upper 64-bit segment of the MD5 hash of the `string` as a `UBIGINT`.

<SqlLogicTest id="reference/sql/functions/text/md5_number_upper" />

#### `nfc_normalize(string)`

Converts `string` to Unicode NFC normalized string. Useful for comparisons and ordering if text data is mixed between NFC normalized and not.

<SqlLogicTest id="reference/sql/functions/text/nfc_normalize" />

#### `not_ilike_escape(string, like_specifier, escape_character)`

Returns `false` if the `string` matches the `like_specifier` (see [Pattern Matching](./pattern-matching.md)) using case-insensitive matching. `escape_character` is used to search for wildcard characters in the `string`.

<SqlLogicTest id="reference/sql/functions/text/not_ilike_escape" />

#### `not_like_escape(string, like_specifier, escape_character)`

Returns `false` if the `string` matches the `like_specifier` (see [Pattern Matching](./pattern-matching.md)) using case-sensitive matching. `escape_character` is used to search for wildcard characters in the `string`.

<SqlLogicTest id="reference/sql/functions/text/not_like_escape" />

#### `overlay(string PLACING replacement FROM start [FOR count])`

Replaces `count` characters of `string`, starting from character `start`, with `replacement`: `overlay('Txxxxas' PLACING 'hom' FROM 2 FOR 4)` is `Thomas`. `count` defaults to the length of `replacement`.

#### `parse_dirname(path[, separator])`

Returns the top-level directory name from the given `path`. `separator` options: `system`, `both_slash` (default), `forward_slash`, `backslash`.

<SqlLogicTest id="reference/sql/functions/text/parse_dirname" />

#### `parse_dirpath(path[, separator])`

Returns the head of the `path` (the pathname until the last slash) similarly to Python's [`os.path.dirname`](https://docs.python.org/3.7/library/os.path.html#os.path.dirname). `separator` options: `system`, `both_slash` (default), `forward_slash`, `backslash`.

<SqlLogicTest id="reference/sql/functions/text/parse_dirpath" />

#### `parse_filename(string[, trim_extension][, separator])`

Returns the last component of the `path` similarly to Python's [`os.path.basename`](https://docs.python.org/3.7/library/os.path.html#os.path.basename) function. If `trim_extension` is `true`, the file extension will be removed (defaults to `false`). `separator` options: `system`, `both_slash` (default), `forward_slash`, `backslash`.

<SqlLogicTest id="reference/sql/functions/text/parse_filename" />

#### `parse_path(path[, separator])`

Returns a list of the components (directories and filename) in the `path` similarly to Python's [`pathlib.parts`](https://docs.python.org/3/library/pathlib.html#pathlib.PurePath.parts) function. `separator` options: `system`, `both_slash` (default), `forward_slash`, `backslash`.

<SqlLogicTest id="reference/sql/functions/text/parse_path" />

#### `path_join(path, ...)`

Joins the parts of a path with `/` and resolves `.` and `..` in the result: `path_join('data', '2026', 'a.csv')` is `data/2026/a.csv`. An absolute path can only follow a path that contains it: `path_join('/data', '/data/a.csv')` is `/data/a.csv`, and `path_join('/data', '/tmp/a.csv')` fails.

#### `position(search_string IN string)`

Return location of first occurrence of `search_string` in `string`, counting from 1. Returns 0 if no match found. Aliases: `instr`, `strpos`.

<SqlLogicTest id="reference/sql/functions/text/position_in" />

#### `prefix(string, search_string)`

Returns `true` if `string` starts with `search_string`.

<SqlLogicTest id="reference/sql/functions/text/prefix" />

#### `printf(format, ...)`

Formats a `string` using [printf syntax](#printf-syntax).

<SqlLogicTest id="reference/sql/functions/text/printf" />

#### `quote_ident(string)`

Returns `string` as an SQL identifier, in double quotes if it needs them: `quote_ident('Order Items')` is `"Order Items"`, and `quote_ident('orders')` is `orders`.

#### `quote_literal(value)`

Returns `value` as an SQL string literal in single quotes: `quote_literal('O''Reilly')` is `'O''Reilly'`. Returns `NULL` if `value` is `NULL`.

#### `quote_nullable(value)`

Returns `value` as an SQL string literal in single quotes, or the text `NULL` if `value` is `NULL`.

#### `read_text(source)`

A table function that returns the content from `source` (a filename, a list of filenames, or a glob pattern); query it with `FROM`. It yields `filename`, `content`, `size` and `last_modified` columns, with `content` as a `VARCHAR`. The file content is first validated to be valid UTF-8. If `read_text` attempts to read a file with invalid UTF-8 an error is thrown suggesting to use `read_blob` instead. See the [`read_text` guide](../../../data/index.md#read_text) for more details.

<SqlLogicTest id="reference/sql/functions/text/read_text" />

#### `regexp_escape(string)`

Escapes special patterns to turn `string` into a regular expression similarly to Python's [`re.escape` function](https://docs.python.org/3/library/re.html#re.escape).

<SqlLogicTest id="reference/sql/functions/text/regexp_escape" />

#### `regexp_extract(string, regex[, group][, options])`

If `string` contains the `regex` pattern, returns the capturing group specified by optional parameter `group`; otherwise, returns the empty string. The `group` must be a constant value. If no `group` is given, it defaults to 0. A set of optional [regex `options`](./pattern-matching.md#options-for-regular-expression-functions) can be set.

<SqlLogicTest id="reference/sql/functions/text/regexp_extract" />

#### `regexp_extract(string, regex, name_list[, options])`

If `string` contains the `regex` pattern, returns the capturing groups as a struct with corresponding names from `name_list`; otherwise, returns a struct with the same keys and empty strings as values. A set of optional [regex `options`](./pattern-matching.md#options-for-regular-expression-functions) can be set.

<SqlLogicTest id="reference/sql/functions/text/regexp_extract_names" />

#### `regexp_extract_all(string, regex[, group[, options]])`

Finds non-overlapping occurrences of the `regex` in the `string` and returns the corresponding values of the capturing `group`. A set of optional [regex `options`](./pattern-matching.md#options-for-regular-expression-functions) can be set.

<SqlLogicTest id="reference/sql/functions/text/regexp_extract_all" />

#### `regexp_extract_all(string, regex, name_list[, options])`

Finds non-overlapping occurrences of `regex` in `string` and returns the capturing groups as a list of structs with corresponding names from `name_list`. A set of optional [regex `options`](./pattern-matching.md#options-for-regular-expression-functions) can be set.

<SqlLogicTest id="reference/sql/functions/text/regexp_extract_all_names" />

<a id="regexp_full_matchstring-regex-col2"></a>

#### `regexp_full_match(string, regex[, options])`

Returns `true` if the entire `string` matches the `regex`. A set of optional [regex `options`](./pattern-matching.md#options-for-regular-expression-functions) can be set.

<SqlLogicTest id="reference/sql/functions/text/regexp_full_match" />

#### `regexp_match(string, regex)`

Returns the capturing groups of the first match of `regex` in `string` as a list: `regexp_match('abc', '(b)(c)')` is `{b,c}`. If `regex` has no capturing group, the list holds the whole match. Returns `NULL` if nothing matches.

#### `regexp_matches(string, regex[, options])`

Returns `true` if `string` contains the `regex`, `false` otherwise. A set of optional [regex `options`](./pattern-matching.md#options-for-regular-expression-functions) can be set. Alias: `regexp_like`.

<SqlLogicTest id="reference/sql/functions/text/regexp_matches" />

#### `regexp_replace(string, regex, replacement[, options])`

If `string` contains the `regex`, replaces the matching part with `replacement`. A set of optional [regex `options`](./pattern-matching.md#options-for-regular-expression-functions) can be set.

<SqlLogicTest id="reference/sql/functions/text/regexp_replace" />

#### `regexp_split_to_table(string, regex)`

Splits the `string` along the `regex` and returns a row for each part.

<SqlLogicTest id="reference/sql/functions/text/regexp_split_to_table" />

#### `repeat(string, count)`

Repeats the `string` `count` number of times.

<SqlLogicTest id="reference/sql/functions/text/repeat" />

#### `replace(string, source, target)`

Replaces any occurrences of the `source` with `target` in `string`.

<SqlLogicTest id="reference/sql/functions/text/replace" />

#### `reverse(string)`

Reverses the `string`.

<SqlLogicTest id="reference/sql/functions/text/reverse" />

#### `right(string, count)`

Extract the right-most `count` characters.

<SqlLogicTest id="reference/sql/functions/text/right" />

#### `right_grapheme(string, count)`

Extracts the right-most `count` grapheme clusters.

<SqlLogicTest id="reference/sql/functions/text/right_grapheme" />

#### `rpad(string, count, character)`

Pads the `string` with the `character` on the right until it has `count` characters. Truncates the `string` on the right if it has more than `count` characters.

<SqlLogicTest id="reference/sql/functions/text/rpad" />

#### `rtrim(string[, characters])`

Removes any occurrences of any of the `characters` from the right side of the `string`. `characters` defaults to `space`.

<SqlLogicTest id="reference/sql/functions/text/rtrim" />

#### `sha1(value)`

Returns a `VARCHAR` with the SHA-1 hash of the `value`.

<SqlLogicTest id="reference/sql/functions/text/sha1" />

#### `sha256(value)`

Returns a `VARCHAR` with the SHA-256 hash of the `value`

<SqlLogicTest id="reference/sql/functions/text/sha256" />

#### `split_part(string, separator, index)`

Splits the `string` along the `separator` and returns the data at the (1-based) `index` of the list. A negative `index` counts from the end: `split_part('a;b;c', ';', -1)` is `c`. If the `index` is outside the bounds of the list, return an empty string (to match PostgreSQL's behavior).

<SqlLogicTest id="reference/sql/functions/text/split_part" />

#### `starts_with(string, search_string)`

Returns `true` if `string` begins with `search_string`. Alias: `^@`.

<SqlLogicTest id="reference/sql/functions/text/starts_with" />

#### `string_split(string, separator)`

Splits the `string` along the `separator`. Aliases: `split`, `str_split`, `string_to_array`.

<SqlLogicTest id="reference/sql/functions/text/string_split" />

#### `string_split_regex(string, regex[, options])`

Splits the `string` along the `regex`. A set of optional [regex `options`](./pattern-matching.md#options-for-regular-expression-functions) can be set. Aliases: `regexp_split_to_array`, `str_split_regex`.

<SqlLogicTest id="reference/sql/functions/text/string_split_regex" />

#### `string_to_array(string, separator, null_string)`

Splits the `string` along the `separator` and returns `NULL` for each part that equals `null_string`: `string_to_array('a,,c', ',', '')` is `{a,NULL,c}`.

#### `strip_accents(string)`

Strips accents from `string`.

<SqlLogicTest id="reference/sql/functions/text/strip_accents" />

#### `strlen(string)`

Number of bytes in `string`. Alias: `octet_length`.

<SqlLogicTest id="reference/sql/functions/text/strlen" />

#### `substring(string, start[, length])`

Extracts substring starting from character `start` up to the end of the string. If optional argument `length` is set, extracts a substring of `length` characters instead. Note that a `start` value of `1` refers to the first character of the `string`. `substr` takes the same arguments.

<SqlLogicTest id="reference/sql/functions/text/substring" />

#### `substring(string, pattern)`

Returns the part of `string` that the first capturing group of the regular expression `pattern` matches, or the whole match when `pattern` has no capturing group; `NULL` when nothing matches. `substring(string FROM pattern)` is the same call.

<SqlLogicTest id="reference/sql/functions/text/substring_pattern" />

#### `substring_grapheme(string, start[, length])`

Extracts substring starting from grapheme clusters `start` up to the end of the string. If optional argument `length` is set, extracts a substring of `length` grapheme clusters instead. Note that a `start` value of `1` refers to the `first` character of the `string`.

<SqlLogicTest id="reference/sql/functions/text/substring_grapheme" />

#### `suffix(string, search_string)`

Returns `true` if `string` ends with `search_string`. Note that [collations](../expressions/collations.md) are not supported. Alias: `ends_with`.

<SqlLogicTest id="reference/sql/functions/text/suffix" />

#### `to_base(number, radix[, min_length])`

Converts `number` to a string in the given base `radix`, optionally padding with leading zeros to `min_length`.

<SqlLogicTest id="reference/sql/functions/text/to_base" />

#### `to_base64(blob)`

Converts a `blob` to a base64 encoded string. Alias: `base64`.

<SqlLogicTest id="reference/sql/functions/text/to_base64" />

#### `translate(string, from, to)`

Replaces each character in `string` that matches a character in the `from` set with the corresponding character in the `to` set. If `from` is longer than `to`, occurrences of the extra characters in `from` are deleted.

<SqlLogicTest id="reference/sql/functions/text/translate" />

#### `trim(string[, characters])`

Removes any occurrences of any of the `characters` from either side of the `string`. `characters` defaults to `space`.

<SqlLogicTest id="reference/sql/functions/text/trim" />

#### `unbin(value)`

Converts a `value` from binary representation to a blob. Alias: `from_binary`.

<SqlLogicTest id="reference/sql/functions/text/unbin" />

#### `unhex(value)`

Converts a `value` from hexadecimal representation to a blob. Alias: `from_hex`.

<SqlLogicTest id="reference/sql/functions/text/unhex" />

#### `unicode(string)`

Returns an `INTEGER` representing the `unicode` codepoint of the first character in the `string`. Alias: `ord`.

<SqlLogicTest id="reference/sql/functions/text/unicode" />

#### `upper(string)`

Converts `string` to upper case. Each character takes its Unicode simple uppercase mapping, so the result has as many characters as `string` and `ß` stays `ß`. Alias: `ucase`.

<SqlLogicTest id="reference/sql/functions/text/upper" />

#### `url_decode(string)`

Decodes a URL from a representation using [Percent-Encoding](https://datatracker.ietf.org/doc/html/rfc3986#section-2.1).

<SqlLogicTest id="reference/sql/functions/text/url_decode" />

#### `url_encode(string)`

Encodes a URL to a representation using [Percent-Encoding](https://datatracker.ietf.org/doc/html/rfc3986#section-2.1).

<SqlLogicTest id="reference/sql/functions/text/url_encode" />

## Text Similarity Functions

These functions are used to measure the similarity of two strings using various [similarity measures](https://en.wikipedia.org/wiki/Similarity_measure).

On text they compare characters (Unicode code points), so `é` and `e` are one substitution apart. On two `BLOB` values they compare bytes, and `hamming` and `jaccard` also take two [`BITSTRING`](../types/binary.md) values, of which they compare bits. A string literal, `NULL` or a parameter without a type is read as text, unless the other argument is a `BLOB` or a `BITSTRING`. Values of different types don't mix: cast one of them.

<!-- markdownlint-disable MD056 -->

| Function                                                                                        | Description                                                                                                                                                                                                                                                                                                                                               |
| :---------------------------------------------------------------------------------------------- | :-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [`damerau_levenshtein(s1, s2)`](#damerau_levenshteins1-s2)                                      | Extension of Levenshtein distance to also include transposition of adjacent characters as an allowed edit operation. In other words, the minimum number of edit operations (insertions, deletions, substitutions or transpositions) required to change one string to another. Characters of different cases (e.g., `a` and `A`) are considered different. |
| [`editdist3(s1, s2)`](#levenshteins1-s2)                                                        | Alias for `levenshtein`.                                                                                                                                                                                                                                                                                                                                  |
| [`editDistanceRatio(s1, s2)`](#editdistanceratios1-s2)                                          | The Levenshtein distance as a similarity: 1 minus the distance divided by the length of the longer string. Returns a number between 0 and 1.                                                                                                                                                                                                              |
| [`editDistanceRatioUTF8(s1, s2)`](#editdistanceratios1-s2)                                      | Alias for `editDistanceRatio`.                                                                                                                                                                                                                                                                                                                            |
| [`hamming(s1, s2)`](#hammings1-s2)                                                              | The Hamming distance between two strings, i.e., the number of positions with different characters for two strings of equal length. Strings must be of equal length. Characters of different cases (e.g., `a` and `A`) are considered different.                                                                                                           |
| [`jaccard(s1, s2)`](#jaccards1-s2)                                                              | The Jaccard similarity between two strings. Characters of different cases (e.g., `a` and `A`) are considered different. Returns a number between 0 and 1.                                                                                                                                                                                                 |
| [`jaro_similarity(s1, s2[, score_cutoff])`](#jaro_similaritys1-s2-score_cutoff)                 | The Jaro similarity between two strings, compared by characters (Unicode code points). Characters of different cases (e.g., `a` and `A`) are considered different. Returns a number between 0 and 1. For similarity < `score_cutoff`, 0 is returned instead. `score_cutoff` defaults to 0.                                                                                                              |
| [`jaro_winkler_similarity(s1, s2[, score_cutoff])`](#jaro_winkler_similaritys1-s2-score_cutoff) | The Jaro-Winkler similarity between two strings, compared by characters (Unicode code points). Characters of different cases (e.g., `a` and `A`) are considered different. Returns a number between 0 and 1. For similarity < `score_cutoff`, 0 is returned instead. `score_cutoff` defaults to 0.                                                                                                      |
| [`levenshtein(s1, s2[, ins_cost, del_cost, sub_cost])`](#levenshteins1-s2)                      | The minimum number of single-character edits (insertions, deletions or substitutions) required to change one string to the other, or with costs their lowest total cost. Characters of different cases (e.g., `a` and `A`) are considered different.                                                                                                      |
| [`levenshtein_less_equal(s1, s2[, ins_cost, del_cost, sub_cost], max_d)`](#levenshtein_less_equals1-s2-ins_cost-del_cost-sub_cost-max_d) | The Levenshtein distance if it is at most `max_d`, and `max_d + 1` if it is larger.                                                                                                                                                                                                                              |
| [`levenshteinRatio(s1, s2)`](#editdistanceratios1-s2)                                           | Alias for `editDistanceRatio`.                                                                                                                                                                                                                                                                                                                            |
| [`levenshteinRatioUTF8(s1, s2)`](#editdistanceratios1-s2)                                       | Alias for `editDistanceRatio`.                                                                                                                                                                                                                                                                                                                            |
| [`mismatches(s1, s2)`](#hammings1-s2)                                                           | Alias for `hamming`.                                                                                                                                                                                                                                                                                                                                      |
| [`rapidfuzz_lcs_seq_similarity(s1, s2[, score_cutoff])`](#rapidfuzz_lcs_seq_similaritys1-s2-score_cutoff) | The length of the longest common subsequence: the number of characters that both strings contain in the same order.                                                                                                                                                                                                                             |
| [`rapidfuzz_osa_distance(s1, s2[, score_cutoff])`](#rapidfuzz_osa_distances1-s2-score_cutoff)   | The optimal string alignment distance: like `levenshtein`, but two swapped adjacent characters count as one edit.                                                                                                                                                                                                                                         |
| [`rapidfuzz_ratio(s1, s2[, score_cutoff])`](#rapidfuzz_ratios1-s2-score_cutoff)                 | The share of characters that both strings contain in the same order. Returns a number between 0 and 100.                                                                                                                                                                                                                                                  |
| [`stringSimilarityRatio(s1, s2)`](#stringsimilarityratios1-s2)                                  | The share of characters that both strings contain in the same order: twice the length of their longest common subsequence, divided by the sum of their lengths. Returns a number between 0 and 1.                                                                                                                                                         |
| [`stringSimilarityRatioUTF8(s1, s2)`](#stringsimilarityratios1-s2)                              | Alias for `stringSimilarityRatio`.                                                                                                                                                                                                                                                                                                                        |

<!-- markdownlint-enable MD056 -->

#### `damerau_levenshtein(s1, s2)`

Extension of Levenshtein distance to also include transposition of adjacent characters as an allowed edit operation. In other words, the minimum number of edit operations (insertions, deletions, substitutions or transpositions) required to change one string to another. Characters of different cases (e.g., `a` and `A`) are considered different.

<SqlLogicTest id="reference/sql/functions/text/damerau_levenshtein" />

#### `editDistanceRatio(s1, s2)`

The Levenshtein distance as a similarity from 0 to 1 (equal strings): 1 minus the distance divided by the length of the longer string. Unlike the distance itself, it means the same for short and long strings, so one threshold fits both. Two empty strings give 1. Aliases: `editDistanceRatioUTF8`, `levenshteinRatio`, `levenshteinRatioUTF8`.

<SqlLogicTest id="reference/sql/functions/text/edit_distance_ratio" />

#### `hamming(s1, s2)`

The Hamming distance between two strings, i.e., the number of positions with different characters for two strings of equal length. Strings must be of equal length. Characters of different cases (e.g., `a` and `A`) are considered different. Alias: `mismatches`.

<SqlLogicTest id="reference/sql/functions/text/hamming" />

On two bit strings it counts the positions with different bits:

<SqlLogicTest id="reference/sql/functions/text/hamming_bits" />

#### `jaccard(s1, s2)`

The Jaccard similarity between two strings: the number of distinct characters found in both, divided by the number of distinct characters found in either. Characters of different cases (e.g., `a` and `A`) are considered different. Returns a number between 0 and 1. An empty string is an error.

<SqlLogicTest id="reference/sql/functions/text/jaccard" />

On two bit strings of equal length it divides the number of bits set in both by the number of bits set in either, and returns 0 when no bit is set:

<SqlLogicTest id="reference/sql/functions/text/jaccard_bits" />

#### `jaro_similarity(s1, s2[, score_cutoff])`

The Jaro similarity between two strings, compared by characters (Unicode code points). Characters of different cases (e.g., `a` and `A`) are considered different. Returns a number between 0 and 1. For similarity < `score_cutoff`, 0 is returned instead. `score_cutoff` defaults to 0.

<SqlLogicTest id="reference/sql/functions/text/jaro_similarity" />

#### `jaro_winkler_similarity(s1, s2[, score_cutoff])`

The Jaro-Winkler similarity between two strings, compared by characters (Unicode code points). Characters of different cases (e.g., `a` and `A`) are considered different. Returns a number between 0 and 1. For similarity < `score_cutoff`, 0 is returned instead. `score_cutoff` defaults to 0.

<SqlLogicTest id="reference/sql/functions/text/jaro_winkler_similarity" />

#### `levenshtein(s1, s2[, ins_cost, del_cost, sub_cost])` {#levenshteins1-s2}

The minimum number of single-character edits (insertions, deletions or substitutions) required to change one string to the other. Characters of different cases (e.g., `a` and `A`) are considered different. Alias: `editdist3`.

<SqlLogicTest id="reference/sql/functions/text/levenshtein" />

`é` is one character of two bytes, so the distance between two `BLOB` values can differ from the one between the texts they encode:

<SqlLogicTest id="reference/sql/functions/text/levenshtein_bytes" />

With costs it is the lowest total cost of turning `s1` into `s2`, where a character added to `s1` costs `ins_cost`, one removed from it `del_cost` and one replaced `sub_cost`. A cost is a whole number from 0 to 2,147,483,647:

<SqlLogicTest id="reference/sql/functions/text/levenshtein_costs" />

#### `levenshtein_less_equal(s1, s2[, ins_cost, del_cost, sub_cost], max_d)`

`levenshtein` for when only small distances matter: the distance if it is at most `max_d`, and `max_d + 1` if it is larger. Without costs it is faster than `levenshtein`, the more so the longer the strings and the smaller `max_d`. A negative `max_d` sets no limit.

<SqlLogicTest id="reference/sql/functions/text/levenshtein_less_equal" />

#### `rapidfuzz_lcs_seq_similarity(s1, s2[, score_cutoff])`

The length of the longest common subsequence: how many characters both strings contain in the same order, not necessarily next to each other. For similarity < `score_cutoff`, 0 is returned instead. `score_cutoff` defaults to 0.

<SqlLogicTest id="reference/sql/functions/text/rapidfuzz_lcs_seq_similarity" />

#### `rapidfuzz_osa_distance(s1, s2[, score_cutoff])`

The optimal string alignment distance: like `levenshtein`, but two swapped adjacent characters count as one edit. In `damerau_levenshtein` swapped characters can be edited again, here they can't, so the distance can be larger. A distance above `score_cutoff` is returned as `score_cutoff + 1`. A negative `score_cutoff` sets no limit.

<SqlLogicTest id="reference/sql/functions/text/rapidfuzz_osa_distance" />

#### `rapidfuzz_ratio(s1, s2[, score_cutoff])`

The share of characters that both strings contain in the same order, as a score from 0 to 100 (equal strings): twice the length of their longest common subsequence, divided by the sum of their lengths, times 100. For a score < `score_cutoff`, 0 is returned instead, and a high `score_cutoff` makes long strings faster to compare. Two empty strings give 100.

<SqlLogicTest id="reference/sql/functions/text/rapidfuzz_ratio" />

#### `stringSimilarityRatio(s1, s2)`

The share of characters that both strings contain in the same order, from 0 to 1 (equal strings): twice the length of their longest common subsequence, divided by the sum of their lengths. Words added to one side lower it less than `editDistanceRatio`. Two empty strings give 1. Alias: `stringSimilarityRatioUTF8`.

<SqlLogicTest id="reference/sql/functions/text/string_similarity_ratio" />

## Formatters

### `format` Syntax

The `format(format, ...)` function formats a string using PostgreSQL-style [`format`](https://www.postgresql.org/docs/current/functions-string.html#FUNCTIONS-STRING-FORMAT) specifiers — each specifier in `format` is replaced by the corresponding argument. (This is PostgreSQL's `format`, not the `{}`-placeholder syntax of the `{fmt}` library.)

A specifier has the form `%[position$][-][width]type`, where `type` is one of:

| Type | Description |
| :--- | :--- |
| `%s` | The argument as a string. |
| `%I` | The argument as a quoted SQL identifier (double-quoted when needed). |
| `%L` | The argument as a quoted SQL literal (single-quoted, embedded quotes escaped; `NULL` becomes `NULL`). |
| `%%` | A literal `%` (consumes no argument). |

Only `s`, `I` and `L` are valid types — any other (e.g. `%d`) raises `unrecognized format() type specifier`.

Basic substitution with `%s`:

<SqlLogicTest id="reference/sql/functions/text/format" />

`%I` and `%L` safely quote identifiers and literals — useful for building SQL dynamically:

<SqlLogicTest id="reference/sql/functions/text/format_identifier_literal" />

Arguments are consumed in order; an explicit position can be given as `%n$` (e.g. `%1$s`), which also lets you reuse and reorder them:

<SqlLogicTest id="reference/sql/functions/text/format_positional" />

An optional minimum field `width`, counted in characters, right-justifies the value (left-justifies with a leading `-`), padding with spaces:

<SqlLogicTest id="reference/sql/functions/text/format_width" />

The width can also come from an argument: `*` takes the next argument and `*n$` argument `n`, before the value's argument is taken. A negative width left-justifies, and a `NULL` width pads nothing:

<SqlLogicTest id="reference/sql/functions/text/format_width_argument" />

### `printf` Syntax

The `printf(format, parameters...)` function formats strings using the [`printf` syntax](https://cplusplus.com/reference/cstdio/printf/).

Format without additional parameters:

<SqlLogicTest id="reference/sql/functions/text/example_014" />

Format a string using arguments in a given order:

<SqlLogicTest id="reference/sql/functions/text/example_015" />

Format a string using positional arguments `%position$formatter`, e.g., the second parameter as a string is encoded as `%2$s`:

<SqlLogicTest id="reference/sql/functions/text/example_016" />

#### Format Specifiers

| Specifier | Description                                                  | Example        |
| :-------- | :----------------------------------------------------------- | :------------- |
| `%b`      | binary                                                       | `10011111`     |
| `%c`      | character code to character                                  | `a`            |
| `%d`      | integer                                                      | `654321`       |
| `%E`      | scientific notation                                          | `3.141593E+00` |
| `%f`      | float                                                        | `4.560000`     |
| `%hd`     | integer truncated to a C `short`                             | `-1039`        |
| `%hhd`    | integer truncated to a C `signed char`                       | `-15`          |
| `%lld`    | integer                                                      | `654321`       |
| `%o`      | octal                                                        | `2375761`      |
| `%s`      | string                                                       | `asd`          |
| `%x`      | hexadecimal                                                  | `9fbf1`        |

#### Formatting Types

Integers:

<SqlLogicTest id="reference/sql/functions/text/example_017" />

Booleans format as `true` and `false`:

<SqlLogicTest id="reference/sql/functions/text/example_018" />

Format datetime values:

<SqlLogicTest id="reference/sql/functions/text/example_019" />

Format a `BLOB` (rendered as a hex string):

<SqlLogicTest id="reference/sql/functions/text/example_020" />

Pad integers with 0s:

<SqlLogicTest id="reference/sql/functions/text/example_021" />

Create timestamps from integers:

<SqlLogicTest id="reference/sql/functions/text/example_022" />

Convert to hexadecimal:

<SqlLogicTest id="reference/sql/functions/text/example_023" />

Convert to binary:

<SqlLogicTest id="reference/sql/functions/text/example_024" />

#### Thousand Separators

Insert thousand separators: `%,d` groups digits with commas, `%.d` with periods, `%'d` with apostrophes and `%_d` with underscores:

<SqlLogicTest id="reference/sql/functions/text/example_025" />

Floats and doubles take them too:

<SqlLogicTest id="reference/sql/functions/text/example_026" />
