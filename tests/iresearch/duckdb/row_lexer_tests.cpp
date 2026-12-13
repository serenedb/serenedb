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

#include <iresearch/execution/operator/csv_scanner/csv_reader_options.hpp>
#include <iresearch/execution/operator/csv_scanner/csv_state_machine.hpp>
#include <iresearch/formats/csv_grammar.hpp>
#include <iresearch/formats/csv_simd.hpp>
#include <iresearch/formats/row_lexer.hpp>
#include <random>
#include <string>
#include <vector>

#include "tests_shared.hpp"

namespace {

struct Counted {
  std::string rows;
  bool invalid;
  bool unterminated;
};

Counted Count(const duckdb::CsvGrammar& grammar, const std::string& buffer,
              duckdb::idx_t size) {
  duckdb::RowLexer lexer(duckdb::RowDialect::DuckDB(grammar), 1,
                         duckdb::idx_t{1} << 20, false);
  duckdb::RowCursor cursor;
  lexer.Start(cursor, 0, true, false);
  cursor.file_start = true;
  duckdb::vector<duckdb::RowCount> rows;
  duckdb::RowShapes shapes{rows,
                           duckdb::NumericLimits<duckdb::idx_t>::Maximum()};
  lexer.CountRows(cursor, buffer.data(), 0, size, true, shapes);
  lexer.FinishCount(cursor, rows);
  Counted counted{"", cursor.invalid, cursor.unterminated};
  for (const auto& row : rows) {
    counted.rows += "[" + std::to_string(row.columns) + "," +
                    std::to_string(row.empty_lines) + "," +
                    std::to_string(row.begin) + "," +
                    std::to_string(static_cast<int64_t>(row.end)) + "," +
                    std::to_string(row.flags) + "]";
  }
  return counted;
}

TEST(RowLexerTest, MultiByteDelimiterNeverMatchesPastTheInputsEnd) {
  constexpr auto kBlock = duckdb::CSV_BLOCK_BYTES;
  duckdb::CSVReaderOptions options;
  for (const bool strict : {false, true}) {
    for (const auto& delimiter :
         {std::string("BA"), std::string("BAA"), std::string("BAAA"),
          std::string("B\0", 2), std::string("B\0\0", 3)}) {
      duckdb::CSVStateMachineOptions machine_options(
        delimiter, '"', '\0', '\0', duckdb::NewLineIdentifier::NOT_SET, strict);
      duckdb::CSVStateMachine machine(options, machine_options);
      const auto grammar = duckdb::CsvGrammar::For(machine);
      const auto tail = delimiter.substr(1);
      for (const auto& input :
           {std::string("\"AAA\"BB"), std::string("x,yB"),
            std::string(60, 'x') + "B", std::string(kBlock - 1, 'x') + "B",
            std::string(2 * kBlock - 1, 'x') + "B"}) {
        SCOPED_TRACE(testing::Message()
                     << "delimiter size=" << delimiter.size()
                     << " strict=" << strict << " input=" << input);
        const auto expected =
          Count(grammar, input + std::string(tail.size() + kBlock, '#'),
                input.size());
        const auto actual =
          Count(grammar, input + tail + std::string(kBlock, 'A'), input.size());
        EXPECT_EQ(expected.rows, actual.rows);
        EXPECT_EQ(expected.invalid, actual.invalid);
        EXPECT_EQ(expected.unterminated, actual.unterminated);
      }
      for (const auto n : {kBlock, 2 * kBlock}) {
        SCOPED_TRACE(testing::Message()
                     << "delimiter size=" << delimiter.size()
                     << " strict=" << strict << " block end=" << n);
        const auto plain = std::string(n, 'x');
        const auto input = std::string(n - 1, 'x') + "B";
        EXPECT_EQ(
          Count(grammar, plain + std::string(tail.size() + kBlock, '#'), n)
            .rows,
          Count(grammar, input + tail + std::string(kBlock, 'A'), n).rows);
      }
    }
  }
}

uint64_t ScalarEqual(const char* block, char byte) {
  uint64_t mask = 0;
  for (int i = 0; i < 64; ++i) {
    mask |= uint64_t(block[i] == byte) << i;
  }
  return mask;
}

TEST(CsvVectorTest, MatchesScalarBytes) {
  std::mt19937_64 rng(1);
  const char specials[] = {',',    '"',    '\n',   '\r', '\\',  ' ',
                           '\x80', '\xC3', '\xFF', '\0', '\x7F'};
  uint8_t low[16];
  uint8_t high[16];
  for (int iter = 0; iter < 20000; ++iter) {
    char block[64];
    for (auto& byte : block) {
      const uint64_t random = rng();
      byte = random % 3 ? specials[(random >> 8) % sizeof(specials)]
                        : static_cast<char>(random >> 16);
    }
    for (int i = 0; i < 16; ++i) {
      low[i] = static_cast<uint8_t>(rng());
      high[i] = static_cast<uint8_t>(rng());
    }
    const char a = specials[iter % sizeof(specials)];
    const char b = specials[(iter / 5) % sizeof(specials)];
    uint64_t non_ascii = 0;
    uint64_t in_table = 0;
    for (int i = 0; i < 64; ++i) {
      const auto byte = static_cast<uint8_t>(block[i]);
      non_ascii |= uint64_t(byte >> 7) << i;
      in_table |= uint64_t((low[byte & 15] & high[byte >> 4]) != 0) << i;
    }
    const duckdb::CsvVector vector(block);
    ASSERT_EQ(ScalarEqual(block, a), vector.Equal(a));
    ASSERT_EQ(ScalarEqual(block, a) | ScalarEqual(block, b),
              vector.EqualAny(a, b));
    ASSERT_EQ((ScalarEqual(block, a) | ScalarEqual(block, b)) != 0,
              vector.ContainsAny(a, b));
    ASSERT_EQ(non_ascii, vector.NonAscii());
    ASSERT_EQ(non_ascii != 0, vector.HasNonAscii());
    ASSERT_EQ(in_table, vector.Lookup(low, high));
    duckdb::CsvVector merged;
    ASSERT_FALSE(merged.Any());
    merged.MergeEqual(vector, a);
    ASSERT_EQ(ScalarEqual(block, a) != 0, merged.Any());
    ASSERT_EQ(ScalarEqual(block, a), merged.NonAscii());
    merged.Merge(vector);
    ASSERT_EQ(ScalarEqual(block, a) | non_ascii, merged.NonAscii());
  }
}

TEST(RowLexerTest, FlagsQuotedFieldsAcrossBlocks) {
  constexpr duckdb::idx_t kColumns = 4;
  duckdb::CSVReaderOptions options;
  duckdb::CSVStateMachineOptions machine_options(
    ",", '"', '"', '\0', duckdb::NewLineIdentifier::SINGLE_N, true);
  duckdb::CSVStateMachine machine(options, machine_options);
  const auto grammar = duckdb::CsvGrammar::For(machine);
  std::mt19937_64 rng(2);
  for (int density = 0; density < 4; ++density) {
    std::string input;
    std::vector<bool> quoted;
    for (int row = 0; row < 400; ++row) {
      for (duckdb::idx_t column = 0; column < kColumns; ++column) {
        const bool quote = rng() % 4 < static_cast<uint64_t>(density);
        std::string value(rng() % 50, 'v');
        if (quote && !value.empty() && rng() % 2) {
          value.insert(rng() % value.size(), "\"\"");
        }
        input += quote ? "\"" + value + "\"" : value;
        input += column + 1 == kColumns ? '\n' : ',';
        quoted.push_back(quote);
      }
    }
    SCOPED_TRACE(testing::Message() << "density=" << density);
    const auto size = input.size();
    input.append(duckdb::CSV_BLOCK_BYTES, '\0');
    duckdb::RowLexer lexer(duckdb::RowDialect::DuckDB(grammar), kColumns,
                           duckdb::idx_t{1} << 20, false);
    duckdb::RowCursor cursor;
    lexer.Start(cursor, 0, true);
    duckdb::RowFields fields;
    fields.Clear();
    ASSERT_TRUE(lexer.Feed(cursor, input.data(), 0, size, true, &fields));
    ASSERT_EQ(quoted.size(), fields.end_count);
    for (duckdb::idx_t i = 0; i < fields.end_count; ++i) {
      ASSERT_EQ(quoted[i], (fields.ends[i] & duckdb::ROW_FIELD_FLAG) != 0)
        << "field " << i;
    }
  }
}

constexpr duckdb::idx_t kEscapeColumns = 4;

template<typename Field>
void ExpectEscapedFields(const duckdb::RowDialect& dialect, char delimiter,
                         Field&& field) {
  std::mt19937_64 rng(3);
  for (int density = 0; density < 4; ++density) {
    std::string input;
    std::vector<duckdb::idx_t> ends;
    std::vector<bool> flagged;
    for (int row = 0; row < 500; ++row) {
      for (duckdb::idx_t column = 0; column < kEscapeColumns; ++column) {
        const auto start = input.size();
        field(rng, density, input);
        ends.push_back(input.size());
        flagged.push_back(input.find_first_of("\"\\", start) !=
                          std::string::npos);
        input += column + 1 == kEscapeColumns ? '\n' : delimiter;
      }
    }
    SCOPED_TRACE(testing::Message() << "density=" << density);
    const auto size = input.size();
    input.append(duckdb::CSV_BLOCK_BYTES, '\0');
    duckdb::RowLexer lexer(dialect, kEscapeColumns, duckdb::idx_t{1} << 20,
                           false);
    duckdb::RowCursor cursor;
    lexer.Start(cursor, 0, true);
    duckdb::RowFields fields;
    fields.Clear();
    ASSERT_TRUE(lexer.Feed(cursor, input.data(), 0, size, true, &fields));
    ASSERT_EQ(ends.size(), fields.end_count);
    for (duckdb::idx_t i = 0; i < fields.end_count; ++i) {
      ASSERT_EQ(ends[i], fields.ends[i] & duckdb::ROW_FIELD_MASK)
        << "field " << i;
      ASSERT_EQ(flagged[i], (fields.ends[i] & duckdb::ROW_FIELD_FLAG) != 0)
        << "field " << i;
    }
  }
}

TEST(RowLexerTest, TextEscapesAcrossBlocks) {
  const std::string pieces[] = {"\\\t",     "\\\n", "\\\\", "\\N", "\\.",
                                "\\\\\\\t", "abc",  "",     "xyz "};
  ExpectEscapedFields(duckdb::RowDialect::PostgresText('\t'), '\t',
                      [&](std::mt19937_64& rng, int density, std::string& out) {
                        for (uint64_t n = rng() % 8; n > 0; --n) {
                          out += rng() % 4 < static_cast<uint64_t>(density)
                                   ? pieces[rng() % 6]
                                   : pieces[6 + rng() % 3];
                        }
                      });
}

TEST(RowLexerTest, PostgresCsvEscapesAcrossBlocks) {
  const std::string quoted[] = {"\\\"", "\\\\", ",",  "\"\"",
                                "\\a",  "\n",   "q,", "\\\\\\\""};
  const std::string plain[] = {"abc", "", "xyz ", "\\", "a\\b"};
  ExpectEscapedFields(duckdb::RowDialect::PostgresCsv(',', '"', '\\'), ',',
                      [&](std::mt19937_64& rng, int density, std::string& out) {
                        for (uint64_t n = rng() % 6; n > 0; --n) {
                          if (rng() % 4 >= static_cast<uint64_t>(density)) {
                            out += plain[rng() % 3];
                          } else if (rng() % 8 == 0) {
                            out += plain[3 + rng() % 2];
                          } else {
                            out += '"';
                            for (uint64_t k = rng() % 6; k > 0; --k) {
                              const auto& piece = quoted[rng() % 8];
                              if (piece != "\n" || rng() % 16 == 0) {
                                out += piece;
                              }
                            }
                            out += '"';
                          }
                        }
                      });
}

}  // namespace
