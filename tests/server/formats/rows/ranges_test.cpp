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

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <future>
#include <random>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "iresearch/types/limits.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "iresearch/vector/size.hpp"
#include "server/formats/csv/grammar.hpp"
#include "server/formats/csv/reader/option.hpp"
#include "server/formats/csv/reader/state.hpp"
#include "server/formats/rows/lexer.hpp"
#include "server/formats/rows/ranges.hpp"
#include "tests/iresearch/tests_shared.hpp"
#include "tests/server/formats/rows/stream_test_utils.hpp"

namespace {

using duckdb::Allocator;
using duckdb::CsvRangeEntry;
using duckdb::CsvRangeStart;
using duckdb::CSVState;
using duckdb::DConstants;
using duckdb::idx_t;
using duckdb::NewLineIdentifier;
using duckdb::NumericLimits;
using duckdb::ROW_FIELD_FLAG;
using duckdb::ROW_FIELD_MASK;
using duckdb::RowBytes;
using duckdb::RowClaim;
using duckdb::RowDialect;
using duckdb::RowIntake;
using duckdb::RowLexer;
using duckdb::RowRangeReader;
using duckdb::RowRanges;
using duckdb::RowReadResult;
using duckdb::RowSource;
using duckdb::RowTurn;
using duckdb::RowWindow;
using tests::LiveRowStream;
using tests::PlainRowStream;
using tests::RowRangesTestStream;
using tests::TestGrammar;

class CountingRowSource final : public RowRangesTestStream {
 public:
  using RowRangesTestStream::RowRangesTestStream;

  idx_t Read(char* out, idx_t count, idx_t offset) const final {
    const idx_t got = RowRangesTestStream::Read(out, count, offset);
    _read += got;
    return got;
  }

  idx_t BytesRead() const { return _read; }

 private:
  mutable idx_t _read = 0;
};

struct LexedRow {
  idx_t begin;
  std::vector<uint32_t> ends;
  bool operator==(const LexedRow&) const = default;
};

void TakeRows(RowRangeReader& reader, std::vector<LexedRow>& rows) {
  const idx_t ready = reader.Ready();
  const idx_t columns = reader.columns;
  for (idx_t row = 0; row < ready; ++row) {
    LexedRow lexed{reader.RowBegin(row), {}};
    lexed.ends.reserve(columns);
    for (idx_t column = 0; column < columns; ++column) {
      const uint32_t end = reader.fields.ends[row * columns + column];
      lexed.ends.push_back(
        static_cast<uint32_t>(reader.cursor.anchor + (end & ROW_FIELD_MASK)) |
        (end & ROW_FIELD_FLAG));
    }
    rows.push_back(std::move(lexed));
  }
  reader.Emit(ready);
}

idx_t CountRows(RowRangeReader& reader) {
  idx_t rows = 0;
  while (reader.Advance(STANDARD_VECTOR_SIZE) == RowReadResult::ROWS) {
    const auto ready = reader.Ready();
    rows += ready;
    reader.Emit(ready);
  }
  return rows;
}

void Drain(RowRangeReader& reader, std::vector<LexedRow>& rows) {
  while (true) {
    const auto result = reader.Advance(STANDARD_VECTOR_SIZE);
    if (result == RowReadResult::DONE) {
      return;
    }
    ASSERT_EQ(result, RowReadResult::ROWS);
    TakeRows(reader, rows);
  }
}

std::vector<LexedRow> ReadRows(const RowLexer& lexer, RowSource& source) {
  RowRanges ranges{Allocator::DefaultAllocator(),
                   lexer,
                   source,
                   0,
                   std::numeric_limits<idx_t>::max(),
                   DConstants::INVALID_INDEX,
                   true};
  idx_t range = 0;
  if (!ranges.Claim(range)) {
    ADD_FAILURE() << "Could not claim the whole input";
    return {};
  }
  RowRangeReader reader{ranges};
  reader.Start(range, true, false, false);
  std::vector<LexedRow> rows;
  Drain(reader, rows);
  return rows;
}

// The direct reader has no scheduler task to park. Rows become available only
// after the read succeeds and the reader acquires its turn to cut the range.
bool StartIntake(RowRangeReader& reader, idx_t range, bool release) {
  return reader.ReadIntake(range, true, release, false) &&
         reader.ClaimIntake(nullptr) == RowTurn::TAKEN;
}

std::vector<LexedRow> ReadRanges(RowRanges& ranges) {
  RowRangeReader reader{ranges};
  std::vector<LexedRow> rows;
  idx_t range = 0;
  while (ranges.Claim(range)) {
    if (!StartIntake(reader, range, true)) {
      continue;
    }
    Drain(reader, rows);
    ranges.Finish(range);
  }
  return rows;
}

std::vector<LexedRow> ReadRanges(const RowLexer& lexer, RowSource& source,
                                 idx_t range_bytes) {
  RowRanges ranges{Allocator::DefaultAllocator(),     lexer,       source, 0,
                   std::numeric_limits<idx_t>::max(), range_bytes, true};
  return ReadRanges(ranges);
}

void ReadPiece(RowRanges& ranges, RowRangeReader& reader,
               std::vector<LexedRow>& rows, idx_t expected) {
  idx_t range = 0;
  ASSERT_TRUE(ranges.Claim(range));
  ASSERT_TRUE(StartIntake(reader, range, false));
  ASSERT_EQ(reader.Advance(STANDARD_VECTOR_SIZE), RowReadResult::ROWS);
  ASSERT_EQ(reader.Ready(), expected);
  TakeRows(reader, rows);
  ASSERT_EQ(reader.Advance(STANDARD_VECTOR_SIZE), RowReadResult::DONE);
  ranges.Finish(range);
}

std::vector<LexedRow> ReadLive(LiveRowStream& live, std::string_view input,
                               auto read, auto next_piece) {
  // Either side may fail while its peer is waiting for data or a read request.
  auto reader = std::async(std::launch::async, [&] {
    absl::Cleanup wake = [&] { live.Close(); };
    return read();
  });
  absl::Cleanup close = [&] { live.Close(); };
  for (idx_t at = 0; at < input.size();) {
    const idx_t piece = std::min<idx_t>(next_piece(at), input.size() - at);
    if (!live.AwaitReader()) {
      ADD_FAILURE() << "Reader stopped requesting data at byte " << at;
      std::move(close).Invoke();
      return reader.get();
    }
    live.Append(input.substr(at, piece));
    at += piece;
  }
  EXPECT_TRUE(live.AwaitReader());
  std::move(close).Invoke();
  return reader.get();
}

void CheckEnds(const std::vector<LexedRow>& rows,
               const std::vector<LexedRow>& expected) {
  ASSERT_EQ(rows.size(), expected.size());
  for (idx_t row = 0; row < rows.size(); ++row) {
    ASSERT_EQ(rows[row].ends, expected[row].ends) << "row " << row;
  }
}

void AppendLineitemRow(std::string& input, std::mt19937_64& rng,
                       char delimiter) {
  constexpr std::string_view words[] = {"ironic",         "deposits", "a,b",
                                        "slyly \"bold\"", "final",    "x"};
  std::string comment;
  for (idx_t i = 0; i < 1 + rng() % 6; ++i) {
    comment += words[rng() % 6];
    comment += ' ';
  }
  if (delimiter == '\t') {
    for (auto& c : comment) {
      c = c == ',' || c == '"' ? ';' : c;
    }
  } else if (comment.find_first_of(",\"") != std::string::npos) {
    std::string quoted;
    quoted.reserve(2 * comment.size() + 2);
    quoted += '"';
    for (const char c : comment) {
      quoted += c;
      if (c == '"') {
        quoted += '"';
      }
    }
    quoted += '"';
    comment = std::move(quoted);
  }
  for (idx_t column = 0; column < 15; ++column) {
    absl::StrAppend(&input, rng() % 100000);
    input += column == 10 ? "-01-02" : "";
    input += delimiter;
  }
  absl::StrAppend(&input, comment, "\n");
}

std::string LineitemRows(std::mt19937_64& rng, char delimiter, idx_t minimum,
                         idx_t spread) {
  std::string input;
  input.reserve(minimum * 100);
  for (idx_t row = 0; row < minimum + rng() % spread; ++row) {
    AppendLineitemRow(input, rng, delimiter);
  }
  return input;
}

std::string RandomField(std::mt19937_64& rng, const RowDialect& dialect) {
  std::string field;
  const idx_t size = rng() % 6;
  if (dialect.backslash) {
    constexpr std::string_view tokens[] = {"a",    "b",    " ",   "\\\\",
                                           "\\\t", "\\\n", "\\N", "\\x41"};
    for (idx_t i = 0; i < size; ++i) {
      field += tokens[rng() % 8];
    }
    return field;
  }
  constexpr char plain[] = {'a', 'b', ' '};
  constexpr char special[] = {'a', ',', '\n', '"', ' '};
  if (rng() % 2) {
    for (idx_t i = 0; i < size; ++i) {
      field += plain[rng() % 3];
    }
    return field;
  }
  field += '"';
  for (idx_t i = 0; i < size; ++i) {
    const char c = special[rng() % 5];
    if (c == '"') {
      field += dialect.escape;
    }
    field += c;
  }
  field += '"';
  return field;
}

TEST(RowRangesTest, LiveReaderEmitsRowsBeforeEof) {
  RowLexer lexer{RowDialect::PostgresText('\t'),
                 2,
                 std::numeric_limits<idx_t>::max(),
                 true,
                 false,
                 true};
  LiveRowStream source;
  RowRanges ranges{Allocator::DefaultAllocator(),     lexer,   source, 0,
                   std::numeric_limits<idx_t>::max(), 1 << 21, true};
  RowRangeReader reader{ranges};
  std::vector<LexedRow> rows;
  source.Append("1\t2\n3\t4\n5\t");
  ASSERT_NO_FATAL_FAILURE(ReadPiece(ranges, reader, rows, 2));
  source.Append("6\n7\t8");
  ASSERT_NO_FATAL_FAILURE(ReadPiece(ranges, reader, rows, 1));
  source.Close();
  ASSERT_NO_FATAL_FAILURE(ReadPiece(ranges, reader, rows, 1));
  idx_t range = 0;
  ASSERT_FALSE(ranges.Claim(range));
  ASSERT_TRUE(ranges.AllFinished());
  ASSERT_EQ(rows.size(), 4);
  ASSERT_EQ(rows[2].ends, (std::vector<uint32_t>{9, 11}));
  ASSERT_EQ(rows[3].ends, (std::vector<uint32_t>{13, 15}));
}

TEST(RowRangesTest, LiveRangesMatchWholeInput) {
  std::mt19937_64 rng{43};
  for (idx_t round = 0; round < 40; ++round) {
    const bool text = round % 2;
    const auto dialect = text ? RowDialect::PostgresText('\t')
                              : RowDialect::PostgresCsv(',', '"', '"');
    const auto input = LineitemRows(rng, text ? '\t' : ',', 200, 400);
    RowLexer lexer{dialect, 16,    std::numeric_limits<idx_t>::max(),
                   true,    false, true};
    RowRangesTestStream whole{input};
    const auto expected = ReadRows(lexer, whole);

    const bool viewable = round % 4 >= 2;
    LiveRowStream live{viewable, 1 + rng() % 4};
    const idx_t range_bytes = 256 << (rng() % 6);
    const auto rows = ReadLive(
      live, input, [&] { return ReadRanges(lexer, live, range_bytes); },
      [&](idx_t) { return 1 + rng() % 3000; });
    SCOPED_TRACE(absl::StrCat("round ", round, " range bytes ", range_bytes,
                              " viewable ", viewable));
    ASSERT_FALSE(live.ReadReleased());
    ASSERT_NO_FATAL_FAILURE(CheckEnds(rows, expected));
  }
}

TEST(RowRangesTest, ConcurrentLiveRangesMatchWholeInput) {
  std::mt19937_64 rng{47};
  for (idx_t round = 0; round < 12; ++round) {
    const bool text = round % 2;
    const auto dialect = text ? RowDialect::PostgresText('\t')
                              : RowDialect::PostgresCsv(',', '"', '"');
    const auto input = LineitemRows(rng, text ? '\t' : ',', 3000, 3000);
    RowLexer lexer{dialect, 16,    std::numeric_limits<idx_t>::max(),
                   true,    false, true};
    RowRangesTestStream whole{input};
    auto expected = ReadRows(lexer, whole);

    const bool viewable = round % 4 >= 2;
    LiveRowStream live{viewable, 1 + rng() % 4};
    RowRanges ranges{Allocator::DefaultAllocator(),
                     lexer,
                     live,
                     0,
                     std::numeric_limits<idx_t>::max(),
                     idx_t{1024} << (rng() % 4),
                     true};
    std::array<std::future<std::vector<LexedRow>>, 8> readers;
    absl::Cleanup close = [&] { live.Close(); };
    for (auto& reader : readers) {
      reader = std::async(std::launch::async, [&] {
        absl::Cleanup fail = [&] { ranges.FailIntake(); };
        auto mine = ReadRanges(ranges);
        std::move(fail).Cancel();
        return mine;
      });
    }
    std::mt19937_64 writer_rng{round};
    for (idx_t at = 0; at < input.size();) {
      const idx_t piece =
        std::min<idx_t>(1 + writer_rng() % 5000, input.size() - at);
      live.Append(std::string_view(input).substr(at, piece));
      at += piece;
      std::this_thread::sleep_for(
        std::chrono::microseconds(writer_rng() % 300));
    }
    std::move(close).Invoke();
    std::vector<LexedRow> rows;
    rows.reserve(expected.size());
    for (auto& reader : readers) {
      auto mine = reader.get();
      for (auto& row : mine) {
        rows.push_back(std::move(row));
      }
    }
    const auto by_end = [](const LexedRow& left, const LexedRow& right) {
      return left.ends.back() < right.ends.back();
    };
    absl::c_sort(rows, by_end);
    absl::c_sort(expected, by_end);
    SCOPED_TRACE(absl::StrCat("round ", round, " viewable ", viewable));
    ASSERT_FALSE(live.ReadReleased());
    ASSERT_NO_FATAL_FAILURE(CheckEnds(rows, expected));
  }
}

TEST(RowRangesTest, LivePiecesMatchWholeInput) {
  const std::array dialects = {
    RowDialect::PostgresText('\t'), RowDialect::PostgresCsv(',', '"', '"'),
    RowDialect::PostgresCsv(',', '"', '\\'),
    RowDialect::DuckDB(TestGrammar(',', false, NewLineIdentifier::CARRY_ON)),
    RowDialect::DuckDB(TestGrammar(',', true, NewLineIdentifier::SINGLE_N))};
  std::mt19937_64 rng{41};
  for (idx_t round = 0; round < 600; ++round) {
    const auto& dialect = dialects[round % dialects.size()];
    const idx_t columns = 1 + rng() % 4;
    std::string input;
    const idx_t row_count = rng() % 40;
    for (idx_t row = 0; row < row_count; ++row) {
      for (idx_t column = 0; column < columns; ++column) {
        if (column > 0) {
          input += dialect.delimiter;
        }
        input += RandomField(rng, dialect);
      }
      input += dialect.duckdb && rng() % 2 ? "\r\n" : "\n";
    }
    if (!input.empty() && rng() % 3 == 0) {
      input.resize(input.size() - 1);
    }
    RowLexer lexer{dialect, columns, std::numeric_limits<idx_t>::max(),
                   true,    false,   true};
    RowRangesTestStream whole{input};
    const auto expected = ReadRows(lexer, whole);

    const bool pieces = (round / dialects.size()) % 2;
    const bool viewable = pieces && (round / (2 * dialects.size())) % 2;
    LiveRowStream live{viewable, 1 + round % 3};
    const auto rows = ReadLive(
      live, input,
      [&] {
        return pieces ? ReadRanges(lexer, live, idx_t{64} << (round % 3))
                      : ReadRows(lexer, live);
      },
      [&](idx_t) { return 1 + rng() % 150; });
    SCOPED_TRACE(
      absl::StrCat("round ", round, " viewable ", viewable, " input ", input));
    if (!pieces) {
      ASSERT_EQ(rows, expected);
      continue;
    }
    ASSERT_FALSE(live.ReadReleased());
    ASSERT_NO_FATAL_FAILURE(CheckEnds(rows, expected));
  }
}

void CheckStart(const CsvRangeStart& actual, const CsvRangeStart& expected) {
  ASSERT_EQ(actual.states[0], expected.states[0]);
  ASSERT_EQ(actual.states[1], expected.states[1]);
  ASSERT_EQ(actual.line_end, expected.line_end);
  ASSERT_EQ(actual.last_position, expected.last_position);
}

void CheckEntry(const CsvRangeEntry& actual, const CsvRangeEntry& expected) {
  ASSERT_EQ(actual.computed, expected.computed);
  ASSERT_EQ(actual.first_boundary, expected.first_boundary);
  ASSERT_NO_FATAL_FAILURE(CheckStart(actual.boundary, expected.boundary));
  ASSERT_NO_FATAL_FAILURE(CheckStart(actual.end, expected.end));
}

TEST(RowRangesTest, WaitingRangeComputesMissingTransfers) {
  std::string data;
  for (idx_t row = 0; row < 40; ++row) {
    absl::StrAppend(&data, row,
                    ",\"text with , and\nlines and \"\"quotes\"\" ");
    data.append(row % 7, 'x');
    data += "\"\n";
  }
  const RowDialect dialects[] = {
    RowDialect::PostgresCsv(',', '"', '"'),
    RowDialect::DuckDB(TestGrammar(',', false, NewLineIdentifier::SINGLE_N))};
  for (auto& dialect : dialects) {
    RowLexer lexer{dialect, 2, std::numeric_limits<idx_t>::max(), true};
    RowRangesTestStream source{data};
    RowRanges lazy{
      Allocator::DefaultAllocator(), lexer, source, 0, data.size(), 13, true};
    RowRanges published{
      Allocator::DefaultAllocator(), lexer, source, 0, data.size(), 13, true};
    const idx_t count = lazy.RangeCount();
    ASSERT_GT(count, 100);
    lazy.StartState(count - 1);
    for (idx_t range = 0; range < count; ++range) {
      const auto start = published.StartState(range);
      published.Publish(range, start.states[1],
                        published.Transfer(range, start.states[1]));
      ASSERT_NO_FATAL_FAILURE(CheckStart(lazy.StartState(range), start));
    }
  }
}

TEST(RowRangesTest, LongRowReadsAreBoundedByRangeSize) {
  const std::string field(idx_t{1} << 20, 'a');
  std::string rest;
  for (idx_t row = 0; row < 100; ++row) {
    absl::StrAppend(&rest, "r", row, ",", row, "\n");
  }
  const auto quoted = absl::StrCat("\"", field, "\",1\n", rest);
  const auto crlf = absl::StrCat(field, ",1\r\n", rest);
  const auto plain = absl::StrCat(field, ",1\n", rest);
  struct Case {
    RowDialect dialect;
    const std::string& data;
  };
  const Case cases[] = {
    {RowDialect::PostgresCsv(',', '"', '"'), quoted},
    {RowDialect::DuckDB(TestGrammar(',', true, NewLineIdentifier::SINGLE_N)),
     quoted},
    {RowDialect::DuckDB(TestGrammar(',', false, NewLineIdentifier::CARRY_ON)),
     crlf},
    {RowDialect::PostgresText(','), plain}};
  constexpr CSVState origins[] = {
    CSVState::NOT_SET, CSVState::RECORD_SEPARATOR, CSVState::CARRIAGE_RETURN,
    CSVState::QUOTED,  CSVState::QUOTED_NEW_LINE,  CSVState::STANDARD};
  for (auto& [dialect, data] : cases) {
    RowLexer lexer{dialect, 2, std::numeric_limits<idx_t>::max(), true};
    CountingRowSource source{data};
    RowRanges ranges{Allocator::DefaultAllocator(),
                     lexer,
                     source,
                     0,
                     data.size(),
                     RowWindow::PIECE,
                     true};
    const idx_t count = ranges.RangeCount();
    ASSERT_GT(count, 16);
    RowRangeReader reader{ranges};
    std::vector<LexedRow> rows;
    idx_t range = 0;
    while (ranges.Claim(range)) {
      reader.Start(range, true, false, false);
      ASSERT_NO_FATAL_FAILURE(Drain(reader, rows));
      ranges.Finish(range);
    }
    ASSERT_LT(source.BytesRead(), 3 * data.size());
    RowRangesTestStream whole{data};
    ASSERT_EQ(rows.size(), 101);
    ASSERT_EQ(rows, ReadRows(lexer, whole));

    RowBytes all;
    ranges.ReadInto(all, 0, data.size());
    for (range = 0; range < count; ++range) {
      const idx_t begin =
        range == 0 ? 0 : ranges.SyncAt(ranges.RangeBegin(range) - 1);
      const idx_t end =
        range + 1 == count
          ? data.size()
          : std::max(ranges.SyncAt(ranges.RangeEnd(range) - 1), begin);
      for (const auto origin : origins) {
        const auto expected = ranges.LexTransfer(all, begin, end, origin);
        ASSERT_NO_FATAL_FAILURE(
          CheckEntry(ranges.Transfer(range, origin), expected));
        if (begin == end) {
          ASSERT_NO_FATAL_FAILURE(
            CheckEntry(ranges.Entry(range, origin), expected));
        }
      }
    }
  }
}

TEST(RowRangesTest, EmittedRowsKeepTheirWindows) {
  std::string data;
  data.reserve(3000 * 206);
  for (idx_t row = 0; row < 3000; ++row) {
    absl::StrAppend(&data, row, ",");
    data.append(200, static_cast<char>('a' + row % 26));
    data += '\n';
  }
  RowLexer lexer{RowDialect::PostgresCsv(',', '"', '"'), 2, 1 << 20, true};
  RowRangesTestStream source{data};
  RowRanges ranges{Allocator::DefaultAllocator(), lexer, source, 0, data.size(),
                   (data.size() + 1) / 2,         true};
  ASSERT_EQ(ranges.RangeCount(), 2);
  idx_t range = DConstants::INVALID_INDEX;
  ASSERT_TRUE(ranges.Claim(range));
  ASSERT_EQ(range, 0);
  RowRangeReader reader{ranges};
  reader.Start(0, true, false, false);
  ASSERT_EQ(reader.Advance(1), RowReadResult::ROWS);
  const auto first = reader.window.bytes;
  ASSERT_TRUE(first);
  const std::string first_bytes(first->data, first->size);
  idx_t rows = reader.Ready();
  reader.Emit(rows);
  rows += CountRows(reader);
  ranges.Finish(0);
  const auto last = reader.window.bytes;
  ASSERT_NE(last, first);
  ASSERT_TRUE(last);
  const std::string last_bytes(last->data, last->size);
  ASSERT_TRUE(ranges.Claim(range));
  ASSERT_EQ(range, 1);
  reader.Start(1, true, false, false);
  ASSERT_NE(reader.window.bytes, first);
  ASSERT_NE(reader.window.bytes, last);
  rows += CountRows(reader);
  ASSERT_EQ(rows, 3000);
  ASSERT_EQ(std::string_view(first->data, first_bytes.size()), first_bytes);
  ASSERT_EQ(std::string_view(last->data, last_bytes.size()), last_bytes);
}

TEST(RowRangesTest, ReadAtEndRetainsMemory) {
  const std::string data = "a,b\nc,d\n";
  RowLexer lexer{RowDialect::PostgresCsv(',', '"', '"'), 2, 1 << 20, true};
  RowRangesTestStream source{data};
  RowRanges ranges{Allocator::DefaultAllocator(), lexer, source, 0, data.size(),
                   DConstants::INVALID_INDEX,     true};
  RowBytes bytes;
  ranges.ReadInto(bytes, data.size(), 16);
  ASSERT_EQ(bytes.size, 0);
  ASSERT_EQ(bytes.offset, data.size());
  ASSERT_EQ(bytes.capacity, 1);
  ASSERT_TRUE(bytes.data);
}

TEST(RowRangesTest, IntakeWaitsForPendingCut) {
  const std::string data = "{\"a\":1}\n{\"a\":2}\n";
  PlainRowStream source{data};
  RowRanges ranges{Allocator::DefaultAllocator(), source, 0,
                   std::numeric_limits<idx_t>::max(), 1 << 20};
  ASSERT_TRUE(ranges.Intake());
  idx_t first = DConstants::INVALID_INDEX;
  idx_t second = DConstants::INVALID_INDEX;
  ASSERT_TRUE(ranges.Claim(first));
  ASSERT_TRUE(ranges.Claim(second));
  ASSERT_EQ(first, 0);
  ASSERT_EQ(second, 1);
  idx_t from = DConstants::INVALID_INDEX;
  ASSERT_TRUE(ranges.ClaimRead(first, from));
  ASSERT_EQ(from, 0);
  ranges.FoundEnd(data.size());
  ranges.PassRead(data.size());
  RowClaim claim;
  ASSERT_TRUE(ranges.ClaimCut(first, claim));
  ASSERT_EQ(claim.begin, 0);
  ASSERT_FALSE(ranges.AllFinished());
  ranges.Cut(data.size(), nullptr, data.size(), CSVState::RECORD_SEPARATOR,
             DConstants::INVALID_INDEX);
  ASSERT_FALSE(ranges.AllFinished());
  idx_t third = DConstants::INVALID_INDEX;
  ASSERT_FALSE(ranges.Claim(third));
  ASSERT_TRUE(ranges.ClaimRead(second, from));
  ASSERT_EQ(from, data.size());
  ranges.PassRead(from);
  ASSERT_FALSE(ranges.ClaimCut(second, claim));
  ASSERT_FALSE(ranges.AllFinished());
  ASSERT_TRUE(ranges.Finish(first));
  ASSERT_TRUE(ranges.AllFinished());
}

TEST(RowRangesTest, ShortRowsStayNearRangeSize) {
  struct Case {
    RowDialect dialect;
    std::string_view row;
    idx_t range_bytes;
  };
  const Case cases[] = {
    {RowDialect::PostgresText('\t'), "1\n", 64},
    {RowDialect::PostgresText('\t'), "\n", 64},
    {RowDialect::PostgresText('\t'), "1\r\n", 64},
    {RowDialect::DuckDB(TestGrammar(',', false, NewLineIdentifier::CARRY_ON)),
     "1\r\n", 65},
    {RowDialect::DuckDB(TestGrammar(',', false, NewLineIdentifier::CARRY_ON)),
     "1\r", 65},
    {RowDialect::DuckDB(TestGrammar(',', true, NewLineIdentifier::NOT_SET)),
     "1\n", 64}};
  for (const auto& test : cases) {
    std::string input;
    input.reserve(5000 * test.row.size());
    for (idx_t i = 0; i < 5000; ++i) {
      input += test.row;
    }
    RowLexer lexer{test.dialect, 1,     std::numeric_limits<idx_t>::max(),
                   true,         false, true};
    RowRangesTestStream source{std::move(input)};
    RowRanges ranges{Allocator::DefaultAllocator(),
                     lexer,
                     source,
                     0,
                     std::numeric_limits<idx_t>::max(),
                     test.range_bytes,
                     true};
    RowRangeReader reader{ranges};
    idx_t range = 0;
    idx_t rows = 0;
    idx_t longest = 0;
    while (ranges.Claim(range)) {
      if (!StartIntake(reader, range, true)) {
        continue;
      }
      longest = std::max(longest, reader.Stop() - reader.Begin());
      rows += CountRows(reader);
      ranges.Finish(range);
    }
    SCOPED_TRACE(absl::StrCat("row ", test.row.size(), " bytes"));
    ASSERT_EQ(rows, 5000);
    ASSERT_LE(longest, test.range_bytes + 2 * test.row.size());
  }
}

TEST(RowRangesTest, EmptyLineRunsKeepEveryRow) {
  std::mt19937_64 rng{7};
  for (const bool crlf : {false, true}) {
    std::string input;
    for (idx_t row = 0; row < 5000; ++row) {
      input += rng() % 4 ? "" : "x\\\\y";
      input += crlf ? "\r\n" : "\n";
    }
    input.append(3000, '\n');
    RowLexer lexer{RowDialect::PostgresText('\t'),
                   1,
                   std::numeric_limits<idx_t>::max(),
                   true,
                   false,
                   true};
    RowRangesTestStream whole{input};
    const auto expected = ReadRows(lexer, whole);
    ASSERT_EQ(expected.size(), 8000);
    for (const idx_t range_bytes :
         {idx_t{1}, idx_t{7}, idx_t{64}, idx_t{1} << 12}) {
      SCOPED_TRACE(absl::StrCat("crlf ", crlf, ", range ", range_bytes));
      RowRangesTestStream stream{input};
      ASSERT_EQ(ReadRanges(lexer, stream, range_bytes), expected);
    }
  }
}

TEST(RowRangesTest, UnquotedEscapesStartingMidStream) {
  auto grammar = TestGrammar(',', false, NewLineIdentifier::SINGLE_N);
  grammar.escape = '\\';
  grammar.quoted_escape = true;
  const auto dialect = RowDialect::DuckDB(grammar);
  ASSERT_TRUE(dialect.unquoted_escape);
  std::string input;
  for (idx_t row = 0; row < 400; ++row) {
    absl::StrAppend(&input, row, row < 200 ? ",plain\n" : ",x\\,y\n");
  }
  RowLexer lexer{dialect, 2,     std::numeric_limits<idx_t>::max(),
                 true,    false, true};
  RowRangesTestStream whole{input};
  const auto expected = ReadRows(lexer, whole);
  ASSERT_EQ(expected.size(), 400);
  for (const idx_t range_bytes : {idx_t{64}, idx_t{1} << 10}) {
    RowRangesTestStream stream{input};
    ASSERT_EQ(ReadRanges(lexer, stream, range_bytes), expected);
  }
}

TEST(RowRangesTest, OversizedRowsCarryOverIntact) {
  struct Case {
    RowDialect dialect;
    std::string_view long_value;
  };
  std::string escaped;
  std::string quoted = "\"";
  std::string unquoted;
  escaped.reserve(20000 * 9);
  quoted.reserve(20000 * 9 + 2);
  unquoted.reserve(20000 * 9);
  for (idx_t i = 0; i < 20000; ++i) {
    escaped += i % 7 ? "abcdefghi" : "abcdefg\\\n";
    quoted += i % 5 ? "abcdefghi" : i % 2 ? "abcdefg\"\"" : "abcdefgh\n";
    unquoted += "abcdefghi";
  }
  quoted += '"';
  const Case cases[] = {
    {RowDialect::PostgresText('\t'), escaped},
    {RowDialect::PostgresCsv(',', '"', '"'), quoted},
    {RowDialect::DuckDB(TestGrammar(',', true, NewLineIdentifier::SINGLE_N)),
     unquoted},
    {RowDialect::DuckDB(TestGrammar(',', true, NewLineIdentifier::SINGLE_N)),
     quoted}};
  for (const auto& test : cases) {
    const char delimiter = test.dialect.backslash ? '\t' : ',';
    std::string input;
    input.reserve(4 * test.long_value.size() + 300 * 10);
    for (idx_t row = 0; row < 300; ++row) {
      absl::StrAppend(&input, row);
      input += delimiter;
      absl::StrAppend(&input, row % 100 == 50 ? test.long_value : "short",
                      "\n");
    }
    input += "end";
    input += delimiter;
    input += test.long_value;
    RowLexer lexer{test.dialect, 2,     std::numeric_limits<idx_t>::max(),
                   true,         false, true};
    RowRangesTestStream whole{input};
    const auto expected = ReadRows(lexer, whole);
    ASSERT_EQ(expected.size(), 301);
    for (const idx_t range_bytes : {idx_t{1} << 10, idx_t{1} << 17}) {
      SCOPED_TRACE(absl::StrCat("dialect backslash ", test.dialect.backslash,
                                ", range ", range_bytes));
      RowRangesTestStream complete{input};
      ASSERT_EQ(ReadRanges(lexer, complete, range_bytes), expected);
      LiveRowStream live;
      const auto rows = ReadLive(
        live, input, [&] { return ReadRanges(lexer, live, range_bytes); },
        [&](idx_t at) { return range_bytes / 3 + at % 97; });
      ASSERT_EQ(rows, expected);
    }
  }
}

TEST(RowRangesTest, FailedIntakeReleasesWaitingReaders) {
  PlainRowStream source{"{\"a\":1}\n{\"a\":2}\n"};
  RowRanges ranges{Allocator::DefaultAllocator(), source, 0,
                   std::numeric_limits<idx_t>::max(), 1 << 20};
  idx_t pieces[4];
  for (auto& piece : pieces) {
    ASSERT_TRUE(ranges.Claim(piece));
  }
  idx_t from = DConstants::INVALID_INDEX;
  ASSERT_TRUE(ranges.ClaimRead(pieces[0], from));
  ranges.PassRead(from);
  auto cutter = std::async(std::launch::async, [&] {
    idx_t at = DConstants::INVALID_INDEX;
    if (!ranges.ClaimRead(pieces[1], at)) {
      return false;
    }
    ranges.PassRead(at);
    RowClaim claim;
    return ranges.ClaimCut(pieces[1], claim);
  });
  absl::Cleanup fail = [&] { ranges.FailIntake(); };
  auto reader = std::async(std::launch::async, [&] {
    idx_t at = DConstants::INVALID_INDEX;
    return ranges.ClaimRead(pieces[3], at);
  });
  std::move(fail).Invoke();
  const bool cut = cutter.get();
  const bool read = reader.get();
  ASSERT_FALSE(cut);
  ASSERT_FALSE(read);
  RowClaim claim;
  ASSERT_FALSE(ranges.ClaimCut(pieces[0], claim));
  idx_t next = DConstants::INVALID_INDEX;
  ASSERT_FALSE(ranges.Claim(next));
}

TEST(RowRangesTest, ReservedRangeThatIsNeverReadReleasesWaitingReaders) {
  PlainRowStream source{"{\"a\":1}\n{\"a\":2}\n"};
  RowRanges ranges{Allocator::DefaultAllocator(), source, 0,
                   std::numeric_limits<idx_t>::max(), 1 << 20};
  idx_t pieces[2];
  for (auto& piece : pieces) {
    ASSERT_TRUE(ranges.Claim(piece));
  }
  RowWindow window{ranges};
  std::future<bool> reader;
  {
    RowIntake intake{window};
    intake.Reserve(pieces[0]);
    reader = std::async(std::launch::async, [&] {
      idx_t at = DConstants::INVALID_INDEX;
      return ranges.ClaimRead(pieces[1], at);
    });
  }
  ASSERT_FALSE(reader.get());
  ASSERT_TRUE(ranges.Failed());
}

TEST(RowRangesTest, IntakeThatPassedItsRangeOnFailsNobody) {
  const std::string input = "{\"a\":1}\n{\"a\":2}\n";
  PlainRowStream source{input};
  RowRanges ranges{Allocator::DefaultAllocator(), source, 0,
                   std::numeric_limits<idx_t>::max(), 1 << 20};
  idx_t pieces[2];
  for (auto& piece : pieces) {
    ASSERT_TRUE(ranges.Claim(piece));
  }
  RowWindow window{ranges};
  {
    RowIntake intake{window};
    intake.Reserve(pieces[0]);
    ASSERT_EQ(intake.Take(1 << 20, nullptr), RowTurn::TAKEN);
    ASSERT_EQ(intake.claim.begin, 0);
    ASSERT_EQ(window.read_to, input.size());
    intake.Cut(window.read_to);
    intake.Reserve(pieces[1]);
    ASSERT_EQ(intake.Take(1 << 20, nullptr), RowTurn::ENDED);
  }
  ASSERT_FALSE(ranges.Failed());
}

}  // namespace
