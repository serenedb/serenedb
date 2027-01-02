# utils

Code that many directories share and that knows nothing of indexes, segments and queries; much of it works on the values of `types` and `vector`. Code that only one other directory needs is in that directory, unless it is a general container or algorithm. A new file goes into the directory of its subject; outside of them are only the macros, constants and small types that nearly every file uses.

| Directory | What is in it |
|---|---|
| `automaton` | matching by automata: regular expressions, wildcards, edit distance |
| `bits` | bits and bytes: SIMD vectors, counting, reading and writing integers |
| `compression` | compression without a file format around it: bit packing, FSST, LZ4 |
| `containers` | maps, sets, lists, caches and buffers the standard library doesn't have |
| `debug` | assertions, code that is never reached, and faults the tests switch on |
| `distance` | how far apart two vectors of numbers or two strings are |
| `encoding` | the encodings of columns: numbers as simpler numbers over one packing, sorted texts as pieces, sets of rows, and the choice between them |
| `error` | errors: the exceptions, PostgreSQL's error codes, and the place in the query |
| `geo` | shapes on the globe: GeoJSON, WKB and their encoding |
| `geo/s2` | shapes the S2 library doesn't have |
| `hash` | cryptographic hashes, and the slots of hash tables that aren't containers |
| `icu` | Unicode text: case, normalization, boundaries, properties, UTF-8 |
| `icu/collation` | the order of strings in a language |
| `icu/datetime` | calendars and time zones |
| `icu/segment` | the same boundaries and cases for many characters at a time |
| `json` | reading and writing JSON |
| `log` | the log |
| `math` | numbers: checked arithmetic, linear algebra, random numbers, searching in sorted ones |
| `memory` | allocators and pointers |
| `meta` | types and enums at compile time: names, registries, a runtime value as a template argument |
| `serializer` | objects as bytes that newer versions still read |
| `sort` | the parts of a sort: keys, merging, radix |
| `string` | strings |
| `sync` | waiting for each other: atomics, doing something once, group commit |
| `system` | the machine and the operating system: threads, clocks, the processor, crashes |

The tables generated from Unicode, CLDR and the time zone database are in `third_party/icu-cmake/`.
