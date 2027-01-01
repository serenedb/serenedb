////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include <absl/strings/str_cat.h>

#include <array>
#include <cstdint>
#include <limits>
#include <random>
#include <string>
#include <string_view>

#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/vector/size.hpp"
#include "server/formats/rows/lexer.hpp"
#include "server/formats/rows/range_lines.hpp"
#include "server/formats/rows/ranges.hpp"
#include "tests/iresearch/tests_shared.hpp"
#include "tests/server/formats/rows/stream_test_utils.hpp"

namespace {

using duckdb::Allocator;
using duckdb::CsvGrammar;
using duckdb::CsvRangeEntry;
using duckdb::CSVState;
using duckdb::idx_t;
using duckdb::NewLineIdentifier;
using duckdb::RangeFailure;
using duckdb::RangeLines;
using duckdb::ROW_FIELD_FLAG;
using duckdb::RowBytes;
using duckdb::RowCursor;
using duckdb::RowDialect;
using duckdb::RowFields;
using duckdb::RowLexer;
using duckdb::RowLookup;
using duckdb::RowRangeReader;
using duckdb::RowRanges;
using duckdb::RowReadResult;
using duckdb::RowSkip;
using duckdb::RowSync;
using tests::PlainRowStream;
using tests::RowRangesTestStream;
using tests::TestGrammar;

constexpr auto kInvalid = duckdb::DConstants::INVALID_INDEX;
constexpr auto kUnknownSize = std::numeric_limits<idx_t>::max();

idx_t ScanLineBreak(const RowDialect& dialect, std::string_view data,
                    idx_t base, idx_t begin, idx_t end, bool eof) {
  const auto at = [&](idx_t position) { return data[position - base]; };
  const bool escapes =
    dialect.escape != '\0' && dialect.escape != dialect.quote;
  for (idx_t position = begin; position < end; position++) {
    const char byte = at(position);
    if (dialect.carriage_terms ? byte != '\n' && byte != '\r'
                               : byte != dialect.line_break) {
      continue;
    }
    if (dialect.carriage_terms && byte == '\r') {
      if (position + 1 >= end) {
        if (!eof) {
          return kInvalid;
        }
      } else if (at(position + 1) == '\n') {
        continue;
      }
    }
    if (escapes && position > base && at(position - 1) == dialect.escape) {
      continue;
    }
    if (escapes && position > base + 1 && at(position - 1) == '\r' &&
        at(position - 2) == dialect.escape) {
      continue;
    }
    return position + 1;
  }
  return kInvalid;
}

TEST(RowBoundaryTest, SyncAfterTextAndCsvLineBreaks) {
  const auto check = [](const RowDialect& dialect, std::string_view input,
                        bool eof, idx_t expected) {
    EXPECT_EQ(RowSync(dialect, input.data(), 0, 0, input.size(), eof), expected)
      << input << ", eof=" << eof;
  };
  const auto text = RowDialect::PostgresText('\t');
  check(text, "a\n\r\nb", true, 4);
  check(text, "a\n\r", false, kInvalid);
  check(text, "a\n\r", true, 2);
  check(text, "a\n\rb", true, 2);
  check(RowDialect::PostgresText('\t', '\r'), "a\r\rb\nc", true, 3);

  const auto csv = RowDialect::PostgresCsv(',', '"', '\\');
  const auto csv_carriage = RowDialect::PostgresCsv(',', '"', '\\', '\r');
  check(csv, "a\r", false, kInvalid);
  check(csv, "a\r", true, kInvalid);
  check(csv_carriage, "a\r", true, 2);
  check(csv_carriage, "a\r\nb\rc", true, 2);
  check(csv, "\nab", true, 1);
  check(csv, "\\\r\nx\ny", true, 5);
  check(csv, "a\nb\r\"c", true, 2);
}

TEST(RowBoundaryTest, SyncMatchesTheByteScanner) {
  CsvGrammar plain;
  plain.delimiter[0] = ',';
  CsvGrammar escaped = plain;
  escaped.escape = '\\';
  const RowDialect dialects[] = {RowDialect::PostgresCsv(',', '\0', '\0'),
                                 RowDialect::PostgresCsv(',', '\0', '\\'),
                                 RowDialect::PostgresCsv(',', '\0', '\\', '\r'),
                                 RowDialect::DuckDB(plain),
                                 RowDialect::DuckDB(escaped)};
  constexpr char breaks[] = {'\n', '\r', '\\'};
  std::mt19937_64 rng(42);
  std::array<char, 300> data;
  for (idx_t round = 0; round < 20'000; ++round) {
    const auto& dialect = dialects[round % std::size(dialects)];
    const idx_t sparsity = idx_t(1) << (rng() % 10);
    const idx_t size = rng() % data.size();
    for (idx_t i = 0; i < size; i++) {
      data[i] = rng() % sparsity == 0 ? breaks[rng() % std::size(breaks)] : 'a';
    }
    const idx_t base = rng() % 100;
    const idx_t begin = base + rng() % (size + 1);
    const idx_t end = begin + rng() % (base + size - begin + 1);
    const bool eof = rng() % 2;
    ASSERT_EQ(RowSync(dialect, data.data(), base, begin, end, eof),
              ScanLineBreak(dialect, std::string_view(data.data(), size), base,
                            begin, end, eof))
      << round;
  }
}

TEST(RowBoundaryTest, ReadIntoDiscoversTheEndOfAStream) {
  const std::string data = "a,b\nc,d\n";
  RowLexer lexer(RowDialect::PostgresCsv(',', '"', '"'), 2, 1 << 20, true);

  PlainRowStream plain(data);
  auto& allocator = Allocator::DefaultAllocator();
  RowRanges unknown_end(allocator, lexer, plain, 0, kUnknownSize, kInvalid,
                        true);
  RowBytes bytes;
  unknown_end.ReadInto(bytes, 0, 100);
  ASSERT_EQ(bytes.size, data.size());
  ASSERT_EQ(unknown_end.Size(), data.size());
  unknown_end.ReadInto(bytes, data.size(), 10);
  ASSERT_EQ(bytes.size, 0);

  RowRanges beyond(allocator, lexer, plain, 0, kUnknownSize, kInvalid, true);
  RowBytes empty;
  beyond.ReadInto(empty, 100, 10);
  ASSERT_EQ(empty.size, 0);
  ASSERT_EQ(beyond.Size(), kUnknownSize);

  RowRangesTestStream known(data);
  RowRanges known_end(allocator, lexer, known, 0, kUnknownSize, kInvalid, true);
  RowBytes known_bytes;
  known_end.ReadInto(known_bytes, 4, 100);
  ASSERT_EQ(known_bytes.size, 4);
  ASSERT_EQ(known_end.Size(), data.size());
}

TEST(RowBoundaryTest, ReadsAndCountsTheSameRows) {
  const std::string data = "a,b\nc,d\n";
  RowLexer lexer(RowDialect::PostgresCsv(',', '"', '"'), 2, 1 << 20, true);
  PlainRowStream source(data);

  RowRanges ranges(Allocator::DefaultAllocator(), lexer, source, 0,
                   kUnknownSize, kInvalid, true);
  idx_t range = kInvalid;
  ASSERT_TRUE(ranges.Claim(range));
  RowRangeReader reader(ranges);
  reader.Start(range, true, true, true);
  ASSERT_TRUE(reader.Active());
  ASSERT_EQ(reader.Range(), 0);
  idx_t rows = 0;
  while (true) {
    const auto result = reader.Advance(STANDARD_VECTOR_SIZE);
    if (result == RowReadResult::DONE) {
      break;
    }
    ASSERT_EQ(result, RowReadResult::ROWS);
    const idx_t ready = reader.Ready();
    rows += ready;
    reader.Emit(ready);
  }
  ASSERT_EQ(rows, 2);
  ASSERT_FALSE(reader.Active());
  ASSERT_TRUE(reader.Finished());
  ASSERT_EQ(reader.Stop(), data.size());

  RowRanges counted(Allocator::DefaultAllocator(), lexer, source, 0,
                    kUnknownSize, kInvalid, true);
  ASSERT_TRUE(counted.Claim(range));
  RowRangeReader counter(counted);
  counter.Start(range, false, false, false);
  ASSERT_EQ(counter.Advance(STANDARD_VECTOR_SIZE), RowReadResult::COUNTED);
  ASSERT_EQ(counter.CountedRows(), 2);
}

TEST(RowBoundaryTest, TransfersAtTheEdgesOfAQuotedInput) {
  const std::string data = "x\",y\nz,w\n";
  RowLexer lexer(RowDialect::PostgresCsv(',', '"', '"'), 2, 1 << 20, true);
  RowRangesTestStream source(data);
  RowRanges ranges(Allocator::DefaultAllocator(), lexer, source, 0, data.size(),
                   kInvalid, true);
  RowBytes bytes;
  ranges.ReadInto(bytes, 0, data.size());
  ASSERT_EQ(ranges.Origin(bytes, 0), CSVState::NOT_SET);
  ASSERT_EQ(ranges.Origin(bytes, 5), CSVState::RECORD_SEPARATOR);
  const auto quoted =
    ranges.LexTransfer(bytes, 0, data.size(), CSVState::QUOTED_NEW_LINE);
  ASSERT_TRUE(quoted.computed);
  ASSERT_EQ(quoted.first_boundary, 5);
  ASSERT_EQ(quoted.end.states[1], CSVState::RECORD_SEPARATOR);

  const std::string crlf = "\nz,w\r\n";
  RowLexer crlf_lexer(
    RowDialect::DuckDB(TestGrammar(',', true, NewLineIdentifier::CARRY_ON)), 2,
    1 << 20, true);
  RowRangesTestStream crlf_source(crlf);
  RowRanges crlf_ranges(Allocator::DefaultAllocator(), crlf_lexer, crlf_source,
                        0, crlf.size(), kInvalid, true);
  RowBytes crlf_bytes;
  crlf_ranges.ReadInto(crlf_bytes, 0, crlf.size());
  const auto after_cr = crlf_ranges.LexTransfer(crlf_bytes, 0, crlf.size(),
                                                CSVState::CARRIAGE_RETURN);
  ASSERT_TRUE(after_cr.computed);
  ASSERT_EQ(after_cr.end.states[1], CSVState::RECORD_SEPARATOR);

  const std::string unterminated = "abc";
  RowRangesTestStream unterminated_source(unterminated);
  RowRanges unterminated_ranges(Allocator::DefaultAllocator(), lexer,
                                unterminated_source, 0, unterminated.size(),
                                kInvalid, true);
  ASSERT_EQ(unterminated_ranges.SyncAt(0), unterminated.size());
}

TEST(RowBoundaryTest, RebasesEventsAndDropsOnlyConsumedFields) {
  RowFields fields;
  fields.Reserve(16);
  for (uint32_t i = 0; i < 4; i++) {
    fields.rows[i] = 100 + i * 10;
  }
  fields.row_count = 4;
  for (uint32_t i = 0; i < 8; i++) {
    fields.ends[i] = 100 + i * 5;
  }
  fields.end_count = 8;
  fields.events.push_back({0, 0, 100});
  fields.events.push_back({3, 1, 140});
  fields.anomalies.push_back({1, 3, 120, 0});
  fields.anomalies.push_back({3, 1, 140, 0});
  fields.extras.push_back(130 | ROW_FIELD_FLAG);
  fields.Rebase(100);
  ASSERT_EQ(fields.rows[0], 0);
  ASSERT_EQ(fields.ends[7], 35);
  ASSERT_EQ(fields.extras[0], (30 | ROW_FIELD_FLAG));
  ASSERT_EQ(fields.anomalies[0].end, 20);
  ASSERT_EQ(fields.events[1].position, 40);
  fields.Drop(2, 4);
  ASSERT_EQ(fields.row_count, 2);
  ASSERT_EQ(fields.end_count, 4);
  ASSERT_EQ(fields.events.size() - fields.event_head, 1);
  ASSERT_EQ(fields.events[fields.event_head].row - fields.base, 1);
  ASSERT_TRUE(fields.HasAnomalies());
  ASSERT_FALSE(fields.Anomaly(0));
  ASSERT_TRUE(fields.Anomaly(1));
  ASSERT_EQ(fields.Anomaly(1)->fields, 1);
  ASSERT_EQ(fields.extras.size(), 1);
  fields.Drop(2, 4);
  ASSERT_FALSE(fields.HasAnomalies());
  ASSERT_TRUE(fields.events.empty());
  ASSERT_TRUE(fields.extras.empty());
}

TEST(RowBoundaryTest, LargeDropsKeepRemainingRowsAndEvents) {
  constexpr idx_t kRows = (idx_t(1) << 20) + 4096;
  RowFields fields;
  fields.Reserve(kRows);
  fields.anomalies.reserve(kRows / 2);
  fields.events.reserve(kRows / 2);
  for (idx_t i = 0; i < kRows; i++) {
    fields.rows[i] = static_cast<uint32_t>(i);
    fields.ends[i] = static_cast<uint32_t>(i);
  }
  fields.row_count = kRows;
  fields.end_count = kRows;
  for (uint32_t row = 0; row < kRows; row += 2) {
    fields.anomalies.push_back({row, 0, row, 0});
    fields.events.push_back({row + 1, 0, row + 1});
  }
  for (idx_t dropped = 0; dropped + 2048 <= kRows - 4096; dropped += 2048) {
    ASSERT_TRUE(fields.Anomaly(0));
    ASSERT_FALSE(fields.Anomaly(1));
    ASSERT_EQ(fields.Anomaly(0)->end, dropped);
    ASSERT_EQ(fields.events[fields.event_head].row - fields.base, 1);
    fields.Drop(2048, 2048);
  }
  ASSERT_LT(fields.base, (idx_t(1) << 20));
  ASSERT_EQ(fields.rows[0], (idx_t(1) << 20));
  ASSERT_TRUE(fields.Anomaly(2));
  ASSERT_EQ(fields.Anomaly(2)->end, (idx_t(1) << 20) + 2);
  ASSERT_EQ(fields.events[fields.event_head].row - fields.base, 1);
  ASSERT_EQ(fields.events[fields.event_head].position, (idx_t(1) << 20) + 1);
}

TEST(RowBoundaryTest, SkipWaitsForTheRestOfACarriageReturn) {
  const auto dialect =
    RowDialect::DuckDB(TestGrammar(',', false, NewLineIdentifier::CARRY_ON));
  RowSkip none(dialect, 0, 5);
  ASSERT_EQ(none.Start(), 5);
  ASSERT_TRUE(none.Feed(nullptr, 5, 5, true));

  RowSkip skip(dialect, 1);
  std::string first(63, 'a');
  first += '\r';
  ASSERT_FALSE(skip.Feed(first.data(), 0, first.size(), false));
  const std::string second = "\nb\n";
  ASSERT_TRUE(
    skip.Feed(second.data(), first.size(), first.size() + second.size(), true));
  ASSERT_EQ(skip.Start(), first.size() + 1);
  ASSERT_TRUE(skip.Feed(nullptr, 0, 0, true));
}

TEST(RowBoundaryTest, PadsSparseRowsAndTheLastRecord) {
  const auto dialect =
    RowDialect::DuckDB(TestGrammar(',', true, NewLineIdentifier::NOT_SET));
  RowLexer lexer(dialect, 10, 1 << 20, true, true, false);

  std::string sparse;
  sparse.reserve(128);
  for (idx_t row = 0; row < 64; row++) {
    sparse += "1\n";
  }
  RowCursor cursor;
  RowFields fields;
  lexer.Start(cursor, 0, true);
  ASSERT_TRUE(
    lexer.Feed(cursor, sparse.data(), 0, sparse.size(), true, &fields));
  CsvRangeEntry entry;
  ASSERT_TRUE(lexer.Finish(cursor, sparse.data(), 0, sparse.size(), true,
                           &fields, CSVState::NOT_SET, entry));
  ASSERT_TRUE(cursor.padded);
  ASSERT_EQ(fields.row_count, 64);
  ASSERT_EQ(fields.end_count, 640);
  ASSERT_EQ(fields.ends[0], 1);
  ASSERT_EQ(fields.ends[1], (1 | ROW_FIELD_FLAG));
  ASSERT_EQ(fields.ends[9], (1 | ROW_FIELD_FLAG));
  ASSERT_EQ(fields.ends[10], 3);
  ASSERT_EQ(fields.ends[639], (127 | ROW_FIELD_FLAG));

  std::string short_by_one;
  short_by_one.reserve(144);
  for (idx_t row = 0; row < 8; row++) {
    short_by_one += "1,2,3,4,5,6,7,8,9\n";
  }
  RowCursor reserved_cursor;
  RowFields reserved;
  reserved.Reserve(4096);
  lexer.Start(reserved_cursor, 0, true);
  ASSERT_TRUE(lexer.Feed(reserved_cursor, short_by_one.data(), 0,
                         short_by_one.size(), true, &reserved));
  ASSERT_EQ(reserved.row_count, 8);
  ASSERT_EQ(reserved.end_count, 80);
  ASSERT_EQ(reserved.ends[8], 17);
  ASSERT_EQ(reserved.ends[9], (17 | ROW_FIELD_FLAG));
  ASSERT_EQ(reserved.ends[79], (143 | ROW_FIELD_FLAG));

  RowLexer three(dialect, 3, 1 << 20, true, true, false);
  const std::string tail = "1,2,3\n4";
  RowCursor tail_cursor;
  RowFields tail_fields;
  three.Start(tail_cursor, 0, true);
  ASSERT_TRUE(
    three.Feed(tail_cursor, tail.data(), 0, tail.size(), true, &tail_fields));
  ASSERT_TRUE(three.Finish(tail_cursor, tail.data(), 0, tail.size(), true,
                           &tail_fields, CSVState::NOT_SET, entry));
  ASSERT_TRUE(tail_cursor.padded);
  ASSERT_EQ(tail_fields.end_count, 6);
  ASSERT_EQ(tail_fields.ends[3], 7);
  ASSERT_EQ(tail_fields.ends[4], (7 | ROW_FIELD_FLAG));
  ASSERT_EQ(tail_fields.ends[5], (7 | ROW_FIELD_FLAG));
}

TEST(RowBoundaryTest, RejectsUnreachedInputAndCountsStrictCarriageReturns) {
  const auto dialect =
    RowDialect::DuckDB(TestGrammar(',', true, NewLineIdentifier::NOT_SET));
  RowLexer lexer(dialect, 3, 1 << 20, true);
  const std::string data = "1,2,3\n";
  RowCursor cursor;
  RowFields fields;
  lexer.Start(cursor, 0, true);
  ASSERT_TRUE(lexer.Feed(cursor, data.data(), 0, 3, false, &fields));
  CsvRangeEntry entry;
  ASSERT_FALSE(lexer.Finish(cursor, data.data(), 0, data.size(), true, &fields,
                            CSVState::NOT_SET, entry));
  ASSERT_FALSE(lexer.Feed(cursor, data.data(), 0, data.size(), true, &fields));

  for (const char delimiter : {',', ' '}) {
    const std::array lone{'a', delimiter, 'c', '\r', 'b', delimiter, 'd', '\n'};
    RowLexer counter(RowDialect::DuckDB(TestGrammar(
                       delimiter, true, NewLineIdentifier::CARRY_ON)),
                     2, 1 << 20, true);
    RowCursor counting;
    counter.Start(counting, 0, true);
    ASSERT_FALSE(
      counter.Feed(counting, lone.data(), 0, lone.size(), true, nullptr));
    RowCursor extracting;
    RowFields lone_fields;
    counter.Start(extracting, 0, true);
    ASSERT_TRUE(counter.Feed(extracting, lone.data(), 0, lone.size(), true,
                             &lone_fields));
    ASSERT_FALSE(lone_fields.events.empty());
  }
}

TEST(RowBoundaryTest, UntrimmedQuotedSpacesAndUnmergedLineBreaks) {
  const auto spaced =
    RowDialect::DuckDB(TestGrammar(' ', true, NewLineIdentifier::NOT_SET));
  ASSERT_FALSE(spaced.quoted_spaces);
  RowLexer lexer(spaced, 2, 1 << 20, true);
  std::string quoted;
  quoted.reserve(66);
  for (idx_t row = 0; row < 11; row++) {
    quoted += "\"a\" b\n";
  }
  RowCursor cursor;
  RowFields fields;
  lexer.Start(cursor, 0, false);
  ASSERT_TRUE(
    lexer.Feed(cursor, quoted.data(), 0, quoted.size(), true, &fields));
  CsvRangeEntry entry;
  ASSERT_TRUE(lexer.Finish(cursor, quoted.data(), 0, quoted.size(), true,
                           &fields, CSVState::NOT_SET, entry));
  ASSERT_EQ(fields.row_count, 11);
  ASSERT_TRUE(cursor.settled);

  auto unmerged =
    RowDialect::DuckDB(TestGrammar(',', true, NewLineIdentifier::NOT_SET));
  unmerged.merge_terms = false;
  RowLexer plain(unmerged, 2, 1 << 20, true);
  std::string rows;
  rows.reserve(64);
  for (idx_t row = 0; row < 16; row++) {
    rows += "a,b\n";
  }
  RowCursor plain_cursor;
  RowFields plain_fields;
  plain.Start(plain_cursor, 0, true);
  ASSERT_TRUE(
    plain.Feed(plain_cursor, rows.data(), 0, rows.size(), true, &plain_fields));
  ASSERT_EQ(plain_fields.row_count, 16);
  ASSERT_EQ(plain_fields.end_count, 32);

  const auto unescaped = RowDialect::PostgresCsv(',', '"', '\0');
  ASSERT_FALSE(unescaped.escape_in_quotes);
  RowLexer postgres(unescaped, 2, 1 << 20, true);
  const std::string quoted_field = "a,\"b\"\n";
  RowCursor postgres_cursor;
  RowFields postgres_fields;
  postgres.Start(postgres_cursor, 0, true);
  ASSERT_TRUE(postgres.Feed(postgres_cursor, quoted_field.data(), 0,
                            quoted_field.size(), true, &postgres_fields));
  ASSERT_EQ(postgres_fields.row_count, 1);
  ASSERT_EQ(postgres_fields.ends[0], 1);
  ASSERT_EQ(postgres_fields.ends[1], (5 | ROW_FIELD_FLAG));
}

TEST(RowBoundaryTest, LineCountsAdvanceWithContiguousRanges) {
  RangeLines lines;
  ASSERT_TRUE(lines.Known(0));
  ASSERT_EQ(lines.Before(0), 0);
  ASSERT_FALSE(lines.Add(2, 5));
  ASSERT_FALSE(lines.Known(1));
  ASSERT_EQ(lines.Before(3), 5);
  ASSERT_TRUE(lines.Add(0, 3));
  ASSERT_TRUE(lines.Known(1));
  ASSERT_FALSE(lines.Known(2));
  ASSERT_EQ(lines.Before(1), 3);
  ASSERT_TRUE(lines.Add(1, 4));
  ASSERT_TRUE(lines.Known(3));
  ASSERT_FALSE(lines.Known(4));
  ASSERT_EQ(lines.Before(3), 12);
  ASSERT_EQ(lines.Before(2), 7);
  ASSERT_FALSE(lines.Add(1, 1));
  ASSERT_EQ(lines.Before(3), 13);
  ASSERT_EQ(lines.Before(2), 8);
}

TEST(RowBoundaryTest, EarliestFailureGetsItsLineNumber) {
  RangeLines lines;
  RangeFailure failure;
  ASSERT_FALSE(failure.Failed());
  ASSERT_FALSE(failure.Line(lines).IsValid());
  ASSERT_TRUE(failure.Fail(3, 7));
  ASSERT_TRUE(failure.Failed());
  ASSERT_FALSE(failure.Fail(3, 7));
  ASSERT_FALSE(failure.Fail(3, 9));
  ASSERT_FALSE(failure.Fail(4, 0));
  ASSERT_TRUE(failure.Fail(3, 2));
  ASSERT_TRUE(failure.Fail(2, 5));
  ASSERT_FALSE(failure.Line(lines).IsValid());
  lines.Add(0, 10);
  ASSERT_FALSE(failure.Line(lines).IsValid());
  lines.Add(1, 20);
  ASSERT_EQ(failure.Line(lines).GetIndex(), 36);
  ASSERT_TRUE(failure.Fail(0, 4));
  ASSERT_EQ(failure.Line(lines).GetIndex(), 5);
}

TEST(RowBoundaryTest, LookupKeepsViewsStableWhenExtendingSegments) {
  std::string data;
  data.reserve(3 * RowLookup::SEGMENT_BYTES + 64);
  for (idx_t i = 0; data.size() < 3 * RowLookup::SEGMENT_BYTES; i++) {
    absl::StrAppend(&data, "row", i, ",value", i, "\n");
  }
  RowLexer lexer(RowDialect::PostgresCsv(',', '"', '"'), 2, 1 << 20, true);
  RowRangesTestStream source(data);
  RowRanges ranges(Allocator::DefaultAllocator(), lexer, source, 0, data.size(),
                   kInvalid, true);
  RowLookup lookup(ranges);

  const auto first = lookup.Find(0, 0, 16);
  ASSERT_TRUE(first.IsValid());
  const auto first_bytes = lookup.bytes;
  const char* first_row = lookup.At(first.GetIndex());
  ASSERT_EQ(std::string_view(first_row, 16),
            std::string_view{data}.substr(0, 16));

  const idx_t later_from = data.size() / 2;
  const auto later =
    lookup.Find(later_from, later_from, data.size() - later_from);
  ASSERT_TRUE(later.IsValid());
  ASSERT_NE(lookup.bytes, first_bytes);
  ASSERT_GE(later.GetIndex(), first.GetIndex() + 16);
  ASSERT_EQ(std::string_view(lookup.At(later.GetIndex()), 32),
            std::string_view{data}.substr(later_from, 32));
  ASSERT_EQ(std::string_view(first_row, 16),
            std::string_view{data}.substr(0, 16));

  const auto window = lookup.Find(16, 16, 16);
  ASSERT_TRUE(window.IsValid());
  const idx_t base = window.GetIndex();
  const auto window_bytes = lookup.bytes;
  const char* window_row = lookup.At(base);
  while (!lookup.Eof()) {
    lookup.Extend(data.size());
  }
  ASSERT_NE(lookup.bytes, window_bytes);
  ASSERT_EQ(std::string_view(window_row, 16),
            std::string_view{data}.substr(16, 16));
  ASSERT_EQ(std::string_view(lookup.At(base), data.size() - 16),
            std::string_view{data}.substr(16));
  ASSERT_EQ(lookup.End() - base, data.size() - 16);
}

}  // namespace
