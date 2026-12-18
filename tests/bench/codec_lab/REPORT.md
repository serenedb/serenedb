# Columnstore codec research -- Phase 1 (2026-11-30)

Corpus: 3315 real columns (102 tables: ClickBench hits, SearchBench otel_logs, NYC taxi, TPC-H/DS SF10, IMDB/JOB,
Public BI), 8 row groups of 122880 rows each, sampled across the source. Lab: `serenedb-bench-micro codec_lab`
(`tests/bench/micro/codec_lab.cpp`, experimental arms in `codec_x_{leaves,int,float,text}.cpp`, branch
`mbkkt/codec-research` in `~/serenedb-scan`). Every arm round-trips (bit-exact) on every column it ran on.
Sizes include validity unless noted; timings are single-threaded ns per row, one worker per L3 group.

## Direction (agreed)
Encodings + optional entropy; LZ is one more encoding (wins on long text); a column carries only a size/speed bias,
concrete codec names become debug/bench settings; per-column metadata at segment or row-group scope is fine.

## Text (1114 columns, 9870 MB raw)
| | MB | vs main auto |
|---|---:|---:|
| main auto | 1628.5 | 1.00 |
| main per-column best of 35 codecs | 1278.8 | 0.79 |
| segment dictionary, zstd 19, auto codes | 951.2 | 0.58 |
| row-group dictionary, zstd 19, auto codes | 1011.6 | 0.62 |
| segment dictionary, zstd 12, auto codes | 1029.9 | 0.63 |
| row-group dictionary, zstd 12, auto codes | 1084.6 | 0.67 |
| segment dictionary, zstd 19, Huffman codes | 1272.1 | 0.78 |
| segment dictionary, zstd 19, bit-packed codes | 1348.5 | 0.83 |

- Why main is big: dictionaries per ~512 KB piece of a row group, 128 KB zstd frames, bit-packed codes.
- Dictionary bytes need LZ: Title's 33 MB of distinct strings -- Huffman alone ~20 MB, FSST 13, OnPair 10, zstd 4.3.
  zstd decode speed is level-independent; level 12 is the encode knee (14x cheaper than 19, +16% size on hits).
  Brotli 11: -2% size, 2x slower decode. LZ4 HC: 64 KB window, useless here. zstd 22: -1% vs 19.
- Codes (row -> entry): per-block choice of identity / bit-packed / Huffman bins / move-to-front(4)+runs+Huffman.
  A 4-entry MTF cache captures the whole MTF gain (Title codes 0.74 MB vs zstd 1.16 vs bit-packed 2.15).
- ClickBench hits sample: AvogadroDB (smallest ClickBench entry) 66.1 MB total; its edge is only the 4 long text
  columns (27.7 MB), where we get 22.5 MB (segment dictionary, zstd 19, MTF codes).
- Speed, 261 non-PBI text columns, dictionary decoded once per segment and kept:

  | | MB | scan | eq |
  |---|---:|---:|---:|
  | bit-packed codes | 333 | 0.28 | 0.65 |
  | Huffman codes | 320 | 0.91 | 1.27 |
  | auto codes | 274 | 1.38 | 1.74 |
  | main auto, object cache on | 447 | 2.32 | 2.43 |
  | main dict_zstd:3, object cache on | 384 | 0.12 | 0.29 |

  Cold (dictionary decoded every scan): 8-10 ns/row, dominated by zstd decompression of the whole dictionary.
  Point reads need the kept dictionary (or a reference+chunks layout: +18-40% size, eq 2.5x faster cold).

## Integers (138 columns, 533 MB raw; pco on 113 of them)
- Per-block best of FOR/delta/RLE/dict/lookback x bit-pack/Huffman bins/FSE bins: 49.8 MB vs pco 51.8, main best 52.2,
  zstd 19 53.6, main auto 56.1. Encodings only (no entropy): 66.5 -- the entropy stage is required.
- Bias curve (fastest single arm within N% of the smallest, per column), 138 columns:
  smallest 86.7 MB @ 1.58 ns/row; within 5% 88.3 @ 0.83; 10% 89.0 @ 0.71; 50% 94.9 @ 0.46; main auto 95.7 @ 0.38.
  At equal size we're near parity (the lab always decodes to int64, ~0.1 ns/row handicap on narrow types);
  the curve extends 9% smaller.
- Bins leaf decode ~0.95 ns/value (Huffman ids 0.4 + offsets 0.54); FSE 1.5-2x slower than Huffman.

## Floats (376 DOUBLE columns; sizes without validity)
- Public BI (364): per-block best 820 MB vs pco 918, main best 978, main auto 1192, main ALP 1481.
  ALP + entropy alone 839 (beats pco). Picks: ALP 53%, bits 22%, pco-style multiplier 18%, dict 6%.
- Speed (35 columns): per-block best 2.9 ns/row; encodings-only best 0.68 ns/row at 1.06x pco; main auto 0.52.

## Known gaps
- Point reads on entropy-coded blocks decode the whole block (100-2000 ns per point): needs small entropy pages
  sharing one table per block.
- Lab output is always int64/double: narrow types are not measured at their real width.
- The size-only per-block oracle picks FSE almost everywhere for a few percent; a speed-aware chooser (Huffman when
  within a few percent, bit packing when entropy saves little) is the bias knob itself.
- zxc: dict_zxc:3 is 14% bigger than dict_lz4:9 for 17% faster scans and dominated in 741 of 1114 text columns.

## Phase 2 progress (2026-11-30)
Chooser: cost = bytes + lambda * modelled decode ns * rows (lambda in bytes per ns per row); one stats pass, sampled
estimates, top-2 trial encodes. Note: a leaf fix (frequent values get their own bin) made the oracles ~1% smaller.
- Integers (138 columns), size vs the per-block oracle: lambda 0 1.008x (0.88x main auto, 25 ns/row encode vs the
  oracle's 297), 0.2 1.032x, 1 1.125x, 5 1.452x. At 0.2 the 9 timed columns scan at 0.63 ns/row (oracle 2.08).
- Floats (376 columns): lambda 0 1.019x (0.90x pco), 1 1.146x, 5 1.356x; encode still 61-96 ns/row.
- Text codes: lambda 0 274.0 MB @ 1.43 ns/row scan, 1 289.5 @ 0.73, 5 324.8 @ 0.27 (261 non-PBI columns, warm).

Gathers (ns per gathered row, densities 50/10/1/0.1/0.01%), 261 text columns, warm / main with object cache:
- main dict_zstd:3 384 MB: 1.8 / 3.1 / 9.4 / 35 / 173; main auto 447 MB: 6.0 / 11.2 / 23.5 / 58 / 213.
- ours, bit-packed codes (random access) 333 MB: 2.0 / 3.8 / 9.7 / 8.8 / 9.0; lambda 5 325 MB: 2.0 / 3.8 / 9.1 / 8.4 / 8.7.
- ours, lambda 1 290 MB (entropy-coded codes): 2.9 / 8.3 / 57 / 506 / 5001 -- whole-block decode per touched block.
Integers: FOR+bp gathers 2-5 ns/row down to 0.1%; entropy-coded blocks 1-24 us/row at 0.01%.
Open: entropy pages with shared tables per block (size bias), float encode cost, native-width output; the user's call on
the default family (random-access-friendly encodings by default, entropy stage only under a size bias).

## Decided families (user, 2026-11-30)
Speed (default) = random-access-friendly encodings; size = entropy stage (Huffman/FSE bins, MTF codes) and LZ
(zstd) dictionaries. Gathers are a first-class metric.

## Text without a cache (cold, 261 non-PBI columns; gathers ns per gathered row at 50/10/1/0.1/0.01%)
| | MB | scan | gathers |
|---|---:|---:|---|
| main auto | 447 | 4.00 | 11 / 27 / 89 / 184 / 507 |
| main dict_fsst | 467 | 4.13 | 14 / 38 / 64 / 106 / 330 |
| speed: segment dict, OnPair 16-bit tokens, slim index (encoded offsets only), bit-packed codes | 440 | 5.84 | 16 / 21 / 42 / 44 / 128 |
| size: segment dict, zstd 19, bit-packed codes | 333 | 4.85 | 12 / 51 / 481 / 4609 / 46712 |
| size, dictionary kept decoded | 333 | 0.28 | 2.5 / 4.3 / 10 / 9.5 / 9.8 |
- Opening a segment dictionary must be O(1) (no per-entry metadata decode): the first random-access layout decoded
  all lengths at open and cost 9.8 us per gathered row at 0.01%.
- Scans and dense gathers of the speed layout decode entry by entry; a bulk decode should bring scans to main's level.
- OnPair with 16-bit tokens is 6-7% smaller than 12-bit (lab change: Codec::Train takes the token width).

## Paged entropy (size family; subagent)
Pages of 256/1024/4096 values sharing one table per block; a second knob (mu, bytes per ns of a sparse row read)
picks the page size per block. Ints at lambda 0: 0.01% gathers 11855 -> 538 ns/row at +0.5% size (mu 1),
172 at +1.4% (mu 10). Floats: 22856 -> 2494 at +1.7% (mu 1), 1073 at +4.7% (mu 10). Native-width output measured
slower than 64-bit (DuckDB's narrow unpack kernels are not faster): dropped.

## JSONBench (983K Bluesky events, 19 shredded columns + record/event JSON as text; 931 MB raw)
main auto 452.6 MB, main per-column best 260.7, ours per-column best 187.1 (-59% vs auto); default family
(zstd 19 dictionary + bit-packed codes) 207.1; OnPair dictionary 346.6. The whole event JSON as text: 86.8 MB
(auto 244.7, zstd:19 121.9) vs ~69 MB for all shredded fields: shredding is for typed access, not size.

## NULLs
Validity is 0.8% of main auto's bytes (29.9 of 3890 MB; ints 2.2%, text ~0): absorbing NULLs into encodings can
save at most 1-2%. Low priority.

## Final chooser tables (ints and floats; full tables in results/lab_subagent/final_tables.md)
lambda = bytes per ns of scan, mu = bytes per ns of a sparse row read; size family = lambda 0, mu 1; speed family
= lambda 1, mu 10.
- Ints, 138 columns, vs main auto: size family 0.893x; speed family 1.053x. Timed (9 columns): size family scan
  1.32 ns/row, 0.01% gathers 549 ns/row; speed family scan 0.48, 0.01% gathers 64; encode 10-22 ns/row.
- Floats, 376 columns, vs main auto / pco: size family 0.727x / 0.947x; speed family 0.831x / 1.08x. Timed
  (35 columns): size family scan 2.25, 0.01% gathers 2083; speed family scan 0.70, 0.01% gathers 188; encode
  32-55 ns/row (target 30 missed; 4-chunk screening would give 27-43 at +0.3-0.5% float size).

## Our own string compression (in progress; zstd is the yardstick only)
All 1114 text columns, segment dictionaries, bit-packed codes (MB): zstd 19 whole dictionary (yardstick) 1346;
OnPair 12-bit 1703, 16-bit 1611; OnPair tokens renumbered by frequency + FSE bins: 12-bit 1571, 16-bit 1497;
front coding of sorted dictionaries + OnPair16/FSE suffixes 1380-1400 (restart 16..none); main auto 1629.
ClickBench Title/URL/Referer/OriginalURL: yardstick 27.9, OnPair16+FSE 41.9, front coding 35.3, main auto 52.5.
Front coding was a measurement only (shared prefixes are worth ~6.5%); the user rejected it as a mechanism (sorted
order + chains + restart knob). Next: RLZ (copies from a per-segment reference chosen by coverage, so prefixes,
suffixes and phrases are single copies; every string decodes alone), entropy-coded copy fields and literals.

## Bounded dictionaries (user's design rule, 2026-11-30)
The strings hash map stays bounded like main's flush (one dedup per row group, a dictionary per ~512 KB column
block); only models (OnPair/FSST tables, RLZ reference) are shared per segment. Per-block codes: identity (unique
blocks), repeats (positions + codes of repeated rows; others are the next new code), or bit-packed.
- All 1114 text columns: speed (fixed 16-bit OnPair tokens, shared table) 1550 MB at 512 KB blocks, 1544 at 2 MB;
  size (ranked tokens + FSE, entropy-coded codes) 1233 at 512 KB, 1181 at 2 MB; main auto 1629, dict_onpair 1688.
- Speed preset with per-row access (indexed token offsets, per-row codes) and a dense/sparse switch per column
  block (cost model: rows + 30 x entries vs 45 per touched row), cold, 261 non-PBI columns: 419 MB (auto 447,
  dict_fsst 467); scan 6.2 ns/row (main 4.0: per-entry dictionary decode, bulk decode needs OnPair token lengths);
  gathers 14 / 21 / 43 / 64 / 276 ns per row (auto 11 / 27 / 89 / 184 / 507).
- RLZ interim (subagent): ClickBench Title/URL/Referer/OriginalURL 34.5 MB with a 4 MB coverage-chosen reference
  (front coding 35.3, OnPair16+FSE 41.9, zstd yardstick 27.9); a shared-reference API for column blocks is next.

## Text, final (2026-11-30): our own encodings, bounded column blocks, shared models
All 1114 text columns, 512 KB column blocks (dedup per row group like main's flush), model shared per segment:
| | MB | vs main auto |
|---|---:|---:|
| main auto | 1629 | |
| speed: OnPair16 table, fixed tokens, identity/repeats/bp codes | 1550 | -5% |
| speed: RLZ reference, bit-packed fields | 1569 | -4% |
| speed: per-column pick of the two | 1497 | -8% |
| size: OnPair16 + ranked tokens with FSE, entropy-coded codes | 1233 | -24% |
| size: RLZ reference + entropy, entropy-coded codes | 1127 | -31% |
| size: per-column pick of the two | 1109 | -32% |
| yardstick: zstd 19 over a segment dictionary, bit-packed codes | 1346 | |
| measurement only: front coding + OnPair16/FSE suffixes | 1400 | |
- ClickBench Title/URL/Referer/OriginalURL: size preset RLZ 29.8 MB (AvogadroDB 27.7, yardstick 27.9).
- Front coding beats the size preset only on 118 columns by 38 MB in total (near-unique URLs and tweets whose
  sorted neighbours share prefixes); template+number splits (c_name-like IDs) would gain only a few MB.
- RLZ (subagent, results/lab_subagent/rlz_*): reference by coverage (-3.7% corpus, -9% hits), 4 MiB reference,
  multi-level hash match finder (-7%); per-string Get 2.4 us (size) / 0.7 us (speed) warm, reference open 2-4 ms.
- Speed preset access (cold): gathers 14 / 21 / 43 / 64 / 276 ns per row vs main auto 11 / 27 / 89 / 184 / 507; scan
  6.2 vs 4.0 ns/row (per-entry dictionary decode; a bulk decode needs OnPair's per-token lengths).

## Encodings x entropy, speed codes with runs, Vortex like-for-like (2026-11-30, evening)
- FSST adds almost nothing next to OnPair16 and RLZ (shared per segment or per column block, entropy off/on): speed
  1355 -> 1350 MB, size 1109 -> 1106 (all 1114 columns). Main's FSST edge came from front coding (`fsst_front.cpp`)
  and from runs in its codes. Front coding still wins 322 columns by 30 MB against the speed preset (URLs, links,
  sequential IDs such as c_name), 1.9 MB against the size preset.
- Speed codes through the integer pipeline (speed weights; identity, repeats or ints, smallest wins): speed preset
  1497 -> 1355 MB (-9.5%; Euro2016 latitude 980 -> 52 KB). OnPair16 alone: 1409 MB non-indexed, 1479 indexed.
- OnPair16 indexed dictionaries decode in one fused pass (decoded size stored per column block, per-token boundaries
  from the table, aligned 16-bit codes): text scan 6.2 -> 3.19 ns/row. Single-row reads open the offsets leaf once
  per dictionary. Gathers between per-row and whole-block decode only the touched entries: 50% 11.7 -> 8.3 ns/row.
- Shared table width (speed preset, 1131 columns incl. JSONBench): 12-bit +1.2% size, 14-bit -0.6%, both slower to
  decode (scan 4.25 / 3.99 vs 3.19: unaligned codes, shorter tokens); 16-bit stays. Software prefetch in the token
  loop: scan 3.19 -> 3.64, dropped.
- RLZ in the speed preset: 7.3 ns/row scans, gathers 3-4x slower than OnPair16; a pick weighted at 1 byte per ns
  per row keeps RLZ on 74 small columns only (406 MB vs 364 by size alone). The shared reference decodes in 2-4 ms,
  which cold sparse gathers pay per column: 3.9 us/row cold vs 0.7 warm at 0.01%.
- Like-for-like (results/vortex_gather.csv, tools/vortex_speed.py): same non-PBI columns, same 122880-row blocks,
  cold; Vortex decode = deserialize + canonicalize, gathers = take + canonicalize; ns per gathered row.

| text, 261 columns, cold | MB | scan | 50% | 10% | 1% | 0.1% | 0.01% |
|---|---:|---:|---:|---:|---:|---:|---:|
| main auto | 446.8 | 4.00 | 10.7 | 27.0 | 89 | 184 | 507 |
| speed (OnPair16 indexed; RLZ where it pays at 1 byte/ns/row) | 406.4 | 2.97 | 7.4 | 11.2 | 28.8 | 68 | 343 |
| Vortex default | 398.6 | 3.64 | 7.9 | 11.7 | 35.2 | 180 | 1556 |
| size (paged OnPair16+FSE / RLZ+entropy, integer-pipeline codes) | 313.6 | 8.35 | 18.4 | 95.7 | 463 | 1389 | 5901 |
| size, models kept open | 313.6 | 8.03 | 17.6 | 92.2 | 425 | 1045 | 2486 |
| Vortex compact | 344.7 | 8.01 | 16.6 | 62.8 | 623 | 6026 | 59692 |

All 1114 text columns (tools/expected.py): speed 1490.0 MB (Vortex default 1601.1, main auto 1628.5), size 1092.8
(Vortex compact 1235.0, ClickHouse best chain 1208.3). The indexed layout (O(1) entry access) costs ~5% of the speed
preset's text size.

| numbers | MB | scan | 50% | 10% | 1% | 0.1% | 0.01% |
|---|---:|---:|---:|---:|---:|---:|---:|
| ints (350): speed | 180.6 | 0.28 | 1.8 | 4.3 | 27 | 55 | 97 |
| ints: Vortex default | 199.5 | 0.26 | 2.0 | 4.7 | 18 | 119 | 967 |
| ints: size | 157.1 | 1.16 | 3.6 | 13 | 142 | 437 | 951 |
| ints: Vortex compact | 153.0 | 2.67 | 6.1 | 27 | 260 | 2546 | 25403 |
| floats+decimals (101): speed | 166.1 | 0.33 | 1.9 | 4.8 | 15 | 25 | 64 |
| floats+decimals: Vortex default | 167.6 | 0.20 | 2.1 | 3.9 | 18 | 89 | 704 |
| floats+decimals: size | 146.0 | 2.24 | 5.8 | 24 | 232 | 551 | 1044 |
| floats+decimals: Vortex compact | 141.4 | 4.45 | 9.5 | 45 | 449 | 4423 | 44244 |

### Fixes after the first comparison (2026-12-01)
- Speed gathers: codes are read per column block in one batch (identity arithmetic, bit-packed leaf cursor, repeats
  walk, RLE runs walked forward instead of a binary search per row); speed codes use direct-access integer encodings
  only (bit-packed leaves; no delta, lookback or entropy leaves: +1.2 MB); entry offsets are read in pairs with one
  unaligned load; single entries decode through the 16-bit loop; dense/sparse switch per dictionary layout.
  10% 16.0 -> 11.2, 1% 44 -> 28.8 ns/row. The code copy loop of scans no longer reloads its bounds: scan 3.19 -> 2.97.
- Size preset single-row reads: codes through the integer pipeline with the size weights (+0.5% vs MTF runs,
  page-level access); OnPair16+FSE tokens paged (256 tokens per FSE page, 256-entry count pages with token starts,
  raw token ids: no per-block rank table, smaller on the timed columns, +2.1% on a broader sample): 0.01% gathers
  93 us -> 2.4 us per row. RLZ+entropy: 8.3 us cold at 0.01% (the per-segment reference decode; 2.7 us with models
  open). A reference stored without entropy: +0.8% size, 5.9 us cold; not taken for the size preset.
- RLZ decode: one fused assembly loop (scan 7.56 -> 6.4-6.9 ns/row), 128-byte literal pages (+0.55% size, 1% gathers
  200 -> 109 ns). Tried and dropped: raw literals (+27% size), OnPair16-coded literals (+16%), a 1 MB or 512 KB
  reference (no scan gain: copies are not latency-bound), prefetching match sources (none). RLZ stays 2x slower to
  scan than OnPair16 (entropy-coded literals + reference copies), so the speed pick uses it only where its saving
  pays for its decode time.
- Remaining differences: size-preset 10% text gathers (96 vs 63 ns, whole-column-block decode of RLZ+entropy at that
  density); float and temporal scans (0.33 / 0.28 vs Vortex 0.20 / 0.18 ns/row); integer 1% gathers (27 vs 18).

### Numbers and size-preset text, second pass (2026-12-01)
- Speed preset for numbers = `plain` integer pipeline: bit-packed or patched leaves only (no entropy-coded leaves);
  FOR, delta (paged), RLE, dictionary and lookback stay. Entropy leaves cost 1.2-1.6 ns/row scans and 115-190 ns
  single rows on the columns where the old speed weights still picked them.
- AVX2 unpacker for the bit-packed layout (LE bit stream; byte shuffle + variable shift, 8 values per step, fused
  frame-of-reference add) replaces DuckDB's scalar 64-bit unpack in every bit-packed decode: integer scans
  0.23 -> 0.19, float scans 0.30 -> 0.19 ns/row.
- Patched leaf: low bits bit-packed (same SIMD decode), exceptions per 1024-row miniblock (counts, 10-bit local
  positions, high bits); width chosen from a bit-width histogram; O(miniblocks) open, search within the row's
  miniblock, sorted gathers walk exceptions forward. Speed preset: integers 192.2 -> 181.7 MB, floats 169.7 -> 158.5.
- Delta pages read exceptions bounded to the page (was the whole miniblock per page): integer 1% gathers 21.6 -> 17.0.
- Tried and dropped for integers: no delta at all (207.5 MB, 1% 8.8 ns), per-row access weight nu (189.9 MB, no
  1% gain), 64-row delta pages (no gain).
- Size-preset text: RLZ+entropy dictionaries switch to whole-block decode earlier (single entries cost ~1 us with
  entropy-coded fields): 10% gathers 95.7 -> 83.9 ns cold (80.3 warm).

| cold, non-PBI columns | MB | scan | 50% | 10% | 1% | 0.1% | 0.01% |
|---|---:|---:|---:|---:|---:|---:|---:|
| ints (350): speed | 181.7 | 0.21 | 1.7 | 3.6 | 17.0 | 43 | 92 |
| ints: Vortex default | 199.5 | 0.26 | 2.0 | 4.7 | 18.3 | 119 | 967 |
| temporal (19): speed | 10.5 | 0.21 | 1.7 | 3.6 | 12.4 | 17 | 31 |
| temporal: Vortex default | 11.2 | 0.18 | 1.1 | 2.6 | 11.1 | 72 | 584 |
| floats+decimals (101): speed | 158.5 | 0.21 | 1.7 | 3.6 | 7.5 | 17 | 48 |
| floats+decimals: Vortex default | 167.6 | 0.20 | 2.1 | 3.9 | 17.5 | 89 | 704 |
| text (261): size | 313.6 | 8.34 | 18.7 | 83.9 | 417 | 1517 | 5833 |
| text: Vortex compact | 344.7 | 8.01 | 16.6 | 62.8 | 623 | 6026 | 59692 |

Whole corpus (tools/expected.py), MB: text speed 1463.5 / size 1093.0 (main auto 1628.5, Vortex default 1601.1,
compact 1235.0); integers (1421 columns) speed 669.4 / size 550.8 (main auto 604.2, Vortex default 754.6, compact
539.5, pco 543.0); temporal (84) speed 40.0 / size 32.4 (main 37.8, Vortex 43.2 / 28.5, pco 31.4); floats+decimals
(376) speed 1149.2 / size 888.9 (main 1214.0, Vortex 1216.4 / 865.4, pco 923.0).
- Open: integer speed preset 11% bigger than main auto (main's zstd/LZ4 find repeated patterns, e.g. ps_suppkey);
  size preset vs Vortex compact on temporal (+14%: pco-style timestamp modelling) and ints/floats (+2-3%); temporal
  scans and dense gathers (64-bit outputs in the lab for DATE, delta prefix sums); size-preset text 10% gathers.

### Third pass (2026-12-01): frames, local dictionaries, day split, native-width scans, text offsets and picks
- Frame kind (integers): a base per 32-256 rows (bit-packed, own scale) and the offsets from it in any leaf; a row is
  two bit reads. On taxi dropoff it matches delta's size (1.646 vs 1.664 MB) at 5.4 instead of 86 ns per 1% gathered
  row; pickup 5% smaller than FOR; best_size picks it with entropy leaves on timestamps.
- Delta whose steps are all equal decodes in closed form (scan and gathers); the model counts it as direct access
  (dimension keys, calendar tables, constant-length string offsets).
- Local dictionaries (integers): one sorted block dictionary, per 64-256-row frame the sorted list of the codes it
  uses, rows store the index into that list; a row is three direct reads. On the public BI columns that lost to main's
  dictionary+zstd it cuts 22-44% (municipality codes 7.9 -> 4.4 bits/row, zip codes 16.0 -> 12.5).
- Access weight nu = 0.0005 per row in the speed preset (smaller delta pages or frames where delta was only a little
  smaller): integers +0.6% size, 0.1% / 0.01% gathers 43 / 91 -> 27 / 58 ns. Larger nu costs more size than it buys.
- Native-width outputs: 4- and 2-byte columns decode into 4- and 2-byte vectors (the lab wrote 8 bytes per row for
  every type, Vortex and main write the column's width); the scale (GCD) multiply is fused into the AVX2 unpack
  (one vpmuludq per 4 values) and the unpack loop is unrolled with its bounds hoisted: DATE scans 0.126 -> 0.070,
  taxi timestamps 0.30 -> 0.21, float scans 0.21 -> 0.16 ns/row.
- Delta pages: prefix sums fused with the copy (no scale multiply when the scale is 1), exception search branch-free,
  pages unpacked only up to the requested row.
- Validity cost: the cheapest of a bitmap, runs, or a sparse position list (Elias-Fano); scattered NULLs (2-7% of
  rows in TPC-DS and public BI) cost a seventh of a bitmap. Modelled, as before; Vortex counts its own compressed
  validity.
- Day split (integers): value = day x M + time of day (M = a day in the column's unit), both parts through the whole
  pipeline; tried when a sample shows concentrated times of day. Temporal speed -5.5%, size -4.2% on the corpus.
- Dictionary candidates up to 65536 distinct values per block (was 16384): blocks of computed ratios (Redfin, Medicare
  charges: 30-40k distinct of 123k rows) now get dictionaries; floats -1.9% (size) / -2.2% (speed) on the corpus.
  Tried and dropped: three trial encodings of distinct families per block (the cost picks faster, bigger encodings:
  +1% speed-preset integers, no measurable gain on the timed columns).
- Indexed text offsets go through the integer pipeline with direct-access encodings (constant-length entries cost
  nothing, frames elsewhere) and are read in pairs: OnPair16 indexed -3.2% on the timed columns (403.7 -> 390.9 MB),
  -4.7% on the corpus (1883.7 -> 1794.2 MB), scans unchanged, 10% gathers 9.6 -> 11.4 ns.
- best_speed text: per column, the smallest bytes + 1 byte per ns of scan per row among OnPair16 indexed, RLZ and
  FSST indexed (FSST indexed wins on hex digests).
- best_size text: per column, the smallest bytes + 0.0075 byte per ns of 10%-gather time per row among paged
  OnPair16+FSE, RLZ+entropy, OnPair16 indexed and FSST indexed. Weight 0 (bytes only) is 313.6 MB with 82.8 ns at
  10%; 0.003 -> 314.5 MB / 76.4 ns; 0.005 -> 318.1 / 66.2; 0.0075 -> 330.2 / 44.9; 0.01 -> 340.3 / 32.9.

| cold, non-PBI columns | MB | scan | 50% | 10% | 1% | 0.1% | 0.01% |
|---|---:|---:|---:|---:|---:|---:|---:|
| text (261): main auto | 446.8 | 4.00 | 10.7 | 27.0 | 89.1 | 184 | 507 |
| text: best_speed | 389.4 | 3.00 | 6.4 | 11.4 | 28.9 | 70 | 361 |
| text: Vortex default | 398.6 | 3.64 | 7.9 | 11.7 | 35.2 | 180 | 1556 |
| text: best_size | 330.2 | 5.60 | 11.4 | 44.9 | 257 | 837 | 2951 |
| text: best_size, bytes only | 313.6 | 8.35 | 17.3 | 82.8 | 418 | 1545 | 5935 |
| text: Vortex compact | 344.7 | 8.01 | 16.6 | 62.8 | 623 | 6026 | 59692 |
| ints (350): main auto | 167.1 | 0.38 | 1.8 | 6.6 | 37.0 | 387 | 2472 |
| ints: best_speed | 174.6 | 0.19 | 0.9 | 2.5 | 13.9 | 27 | 60 |
| ints: Vortex default | 199.5 | 0.26 | 2.0 | 4.7 | 18.3 | 119 | 967 |
| ints: best_size | 152.6 | 1.18 | 2.7 | 12.6 | 132 | 469 | 972 |
| ints: Vortex compact | 153.0 | 2.67 | 6.1 | 27.1 | 260 | 2546 | 25403 |
| temporal (19): main auto | 10.5 | 0.13 | 1.0 | 3.2 | 10.9 | 34 | 127 |
| temporal: best_speed | 10.1 | 0.17 | 1.0 | 2.5 | 10.9 | 12 | 35 |
| temporal: Vortex default | 11.2 | 0.18 | 1.1 | 2.6 | 11.1 | 72 | 584 |
| temporal: best_size | 8.9 | 1.75 | 3.9 | 18.2 | 174 | 499 | 819 |
| temporal: Vortex compact | 8.7 | 3.40 | 7.4 | 33.5 | 334 | 3278 | 32777 |
| floats+decimals (101): main auto | 161.6 | 0.51 | 2.5 | 7.4 | 51.8 | 537 | 3044 |
| floats+decimals: best_speed | 153.9 | 0.16 | 1.0 | 2.7 | 5.8 | 15 | 39 |
| floats+decimals: Vortex default | 167.6 | 0.20 | 2.1 | 3.9 | 17.5 | 89 | 704 |
| floats+decimals: best_size | 142.6 | 2.28 | 5.0 | 24.0 | 241 | 694 | 1200 |
| floats+decimals: Vortex compact | 141.4 | 4.45 | 9.5 | 44.8 | 449 | 4423 | 44244 |

Warm (shared models open): text best_speed 389.3 MB, scan 2.88, 6.3 / 11.3 / 27.5 / 66 / 283 ns; best_size 329.9 MB,
5.37, 11.2 / 43.7 / 246 / 706 / 1620.

Whole corpus (tools/expected.py), MB: text (1114 columns) speed 1405.5 (OnPair16 indexed alone; timings exist only for
the common columns) / size 1093.0 bytes only (main auto 1628.5, Vortex default 1601.1, compact 1235.0); integers
(1421) speed 645.7 / size 543.3 (main auto 604.2, Vortex default 754.6, compact 539.5, pco 543.0); temporal (84)
speed 34.9 / size 28.9 (main 37.8, Vortex 43.2 / 28.5, pco 31.4); floats+decimals (376) speed 1109.1 / size 862.1
(main 1214.0, Vortex 1216.4 / 865.4, pco 923.0).
- Both presets now match or beat their Vortex counterpart on size and on every read metric in every class on the
  common columns, except best_size size on temporal (+2.3%) and floats (+0.8%) there, at 2-40x faster reads; on the
  whole corpus floats best_size is below compact (-0.4%), temporal +1.4%, integers +0.7%.
- Still open: integer best_speed is 7% bigger than main auto on the whole corpus (+4.5% on the common columns):
  main's zstd over dictionary codes and values still wins on public BI columns with repeated multi-row patterns
  (ps_suppkey-like interleavings, hashed keys); our speed preset keeps direct row access instead.

## Data
Results in `~/data/codec/results/` (size_main.csv = main's codecs; xtext_*, xint_timed.csv, pco*, ch_*, vortex_*,
avogadro_hits_cols.txt) and `~/bench/codec/scripts/` (bench scripts, float/int sweeps).
