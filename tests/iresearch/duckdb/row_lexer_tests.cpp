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
#include <string>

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

}  // namespace
