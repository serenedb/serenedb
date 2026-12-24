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

#include <cstddef>
#include <iresearch/common/file_open_flags.hpp>
#include <iresearch/common/file_system.hpp>
#include <iresearch/common/serializer/buffered_file_writer.hpp>
#include <iresearch/common/sql_identifier.hpp>
#include <iresearch/common/typedefs.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/formats/copy_from.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/main/connection.hpp>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "test_resources.hpp"
#include "tests_shared.hpp"

namespace {

using duckdb::CopyNotices;
using duckdb::FileFlags;
using duckdb::Value;

class RecordedNotices final : public CopyNotices {
 public:
  void Notice(const std::string& message) final { messages.push_back(message); }

  std::vector<std::string> messages;
};

class CopyFromTest : public TestBase {
 protected:
  // Only the embedded server has both a database and the PostgreSQL COPY
  // handlers. A private schema keeps the original unqualified SQL isolated.
  void SetUp() final {
    TestBase::SetUp();
    ASSERT_NO_FATAL_FAILURE(Execute("CREATE SCHEMA copy_from_test"));
    _created = true;
    Execute("SET search_path = copy_from_test");
  }

  void TearDown() final {
    if (_created) {
      Execute("DROP SCHEMA copy_from_test CASCADE");
    }
    TestBase::TearDown();
  }

  std::string WriteInput(std::string_view name, std::string_view bytes) const {
    const auto path = (test_dir() / name).string();
    duckdb::BufferedFileWriter out{
      duckdb::FileSystem::GetLocal(tests::Database()), path,
      FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE_NEW};
    out.WriteData(duckdb::const_data_ptr_cast(bytes.data()), bytes.size());
    out.Close();
    return duckdb::SQLString::ToString(path);
  }

  void Execute(std::string_view sql) {
    SCOPED_TRACE(sql);
    const auto result = _connection.Query(sql);
    ASSERT_FALSE(result->HasError()) << result->GetError();
  }

  template<size_t Rows, size_t Columns>
  void CheckRows(std::string_view sql, const Value (&expected)[Rows][Columns]) {
    SCOPED_TRACE(sql);
    const auto result = _connection.Query(sql);
    ASSERT_FALSE(result->HasError()) << result->GetError();
    ASSERT_EQ(result->GetNames().size(), Columns);
    ASSERT_EQ(result->GetTypes().size(), Columns);
    ASSERT_EQ(result->RowCount(), Rows);
    const auto rows = result->Collection().GetRows();
    for (size_t row = 0; row < Rows; ++row) {
      for (size_t column = 0; column < Columns; ++column) {
        const auto actual = rows.GetValue(column, row);
        const auto& wanted = expected[row][column];
        EXPECT_TRUE(Value::DefaultValuesAreEqual(actual, wanted))
          << "row " << row << ", column " << column << " got "
          << actual.ToSQLString() << ", expected " << wanted.ToSQLString();
      }
    }
  }

  void CheckFailure(std::string_view sql, std::string_view message,
                    std::string_view sqlstate, std::string_view context = {}) {
    SCOPED_TRACE(sql);
    const auto result = _connection.Query(sql);
    ASSERT_TRUE(result->HasError());
    const auto& error = result->GetErrorObject();
    EXPECT_EQ(error.RawMessage(), message);
    const auto& extra = error.ExtraInfo();
    const auto state = extra.find("sqlstate");
    ASSERT_NE(state, extra.end());
    EXPECT_EQ(state->second, sqlstate);
    if (!context.empty()) {
      const auto location = extra.find("context");
      ASSERT_NE(location, extra.end());
      EXPECT_EQ(location->second, context);
    }
  }

  duckdb::Connection _connection{tests::Database()};

 private:
  bool _created = false;
};

TEST_F(CopyFromTest, CsvReaderDefaultsAndQuotedNulls) {
  Execute("CREATE TABLE quoted (a VARCHAR, b VARCHAR)");
  const auto copy = absl::StrCat(
    "COPY quoted FROM ", WriteInput("copy_from_duckdb_defaults.csv", "\"\",\n"),
    " (FORMAT csv, ");
  Execute(absl::StrCat(copy, "allow_quoted_nulls false, comment '', skip 0)"));
  CheckRows("SELECT a IS NULL, length(a), b IS NULL FROM quoted",
            {{Value::BOOLEAN(false), 0, Value::BOOLEAN(true)}});
  for (const auto options :
       {"allow_quoted_nulls true)", "allow_quoted_nulls 2)"}) {
    SCOPED_TRACE(options);
    Execute("DELETE FROM quoted");
    Execute(absl::StrCat(copy, options));
    CheckRows("SELECT a IS NULL, b IS NULL FROM quoted",
              {{Value::BOOLEAN(true), Value::BOOLEAN(true)}});
  }
}

TEST_F(CopyFromTest, CsvReaderDelimiterAliases) {
  Execute("CREATE TABLE piped (a VARCHAR, b VARCHAR)");
  const auto path = WriteInput("copy_from_piped.csv", "1|x\n2|y\n");
  for (const auto delimiter : {"DELIMITER", "SEP"}) {
    SCOPED_TRACE(delimiter);
    Execute("DELETE FROM piped");
    Execute(absl::StrCat("COPY piped FROM ", path,
                         " (FORMAT csv, allow_quoted_nulls true, ", delimiter,
                         " '|')"));
    CheckRows("SELECT a, b FROM piped ORDER BY a", {{"1", "x"}, {"2", "y"}});
  }
}

TEST_F(CopyFromTest, ForceNotNullMatchesColumnCaseInsensitively) {
  Execute("CREATE TABLE forced (a VARCHAR, b VARCHAR)");
  // Lowercasing A during parsing would bypass COPY's case-insensitive lookup.
  Execute("SET preserve_identifier_case = 'preserve_case'");
  const auto path = WriteInput("copy_from_forced.csv", ",x\n");
  Execute(absl::StrCat("COPY forced FROM ", path,
                       " (FORMAT csv, FORCE_NOT_NULL (A))"));
  CheckRows("SELECT a IS NULL, length(a), b FROM forced",
            {{Value::BOOLEAN(false), 0, "x"}});
}

TEST_F(CopyFromTest, DefaultMarkerInAnIntegerColumn) {
  Execute("CREATE TABLE defaulted (a INTEGER DEFAULT 7, b VARCHAR)");
  const auto path =
    WriteInput("copy_from_defaulted.txt", "D\tx\n5\ty\n12\tz\n");
  CheckRows(absl::StrCat("COPY defaulted FROM ", path,
                         " (FORMAT text, DEFAULT 'D', RENDERING duckdb)"),
            {{3}});
  CheckRows("SELECT a, b FROM defaulted ORDER BY b",
            {{7, "x"}, {5, "y"}, {12, "z"}});
}

TEST_F(CopyFromTest, HeaderMatchRejectsAnEmptyFile) {
  Execute("CREATE TABLE matched (a VARCHAR, b VARCHAR)");
  const auto path = WriteInput("copy_from_header_empty.csv", "");
  CheckFailure(
    absl::StrCat("COPY matched FROM ", path, " (FORMAT csv, HEADER MATCH)"),
    "wrong number of fields in header line: got 1, expected 2", "22P04",
    R"(COPY matched, line 1: "")");
}

TEST_F(CopyFromTest, HeaderMatchKeepsTheDefaultMarkerLiteral) {
  Execute("CREATE TABLE matched (a VARCHAR, b VARCHAR)");
  const auto path = WriteInput("copy_from_header_default.csv", "a,b\n1,2\n");
  CheckRows(absl::StrCat("COPY matched FROM ", path,
                         " (FORMAT csv, HEADER MATCH, DEFAULT 'a')"),
            {{1}});
  CheckRows("SELECT a, b FROM matched", {{"1", "2"}});
}

TEST_F(CopyFromTest, QuotedFieldNeverCloses) {
  Execute("CREATE TABLE quotes (a VARCHAR)");
  const auto path = WriteInput("copy_from_unterminated.csv", "\"abc");
  CheckFailure(absl::StrCat("COPY quotes FROM ", path, " (FORMAT csv)"),
               "unterminated CSV quoted field", "22P04",
               R"(COPY quotes, line 1: ""abc")");
}

TEST_F(CopyFromTest, CsvKeepsEscapeOutsideQuotes) {
  Execute("CREATE TABLE escaped (a VARCHAR)");
  const auto path = WriteInput("copy_from_escape.csv", "a\\b\n");
  CheckRows(
    absl::StrCat("COPY escaped FROM ", path, " (FORMAT csv, ESCAPE '\\')"),
    {{1}});
  CheckRows("SELECT a FROM escaped", {{"a\\b"}});
}

TEST_F(CopyFromTest, EmptyLineReportsMissingColumn) {
  Execute("CREATE TABLE pairs (a VARCHAR, b VARCHAR)");
  const auto path = WriteInput("copy_from_empty_line.txt", "1\t2\n\n3\t4\n");
  CheckFailure(absl::StrCat("COPY pairs FROM ", path, " (FORMAT text)"),
               R"(missing data for column "b")", "22P04",
               R"(COPY pairs, line 2: "")");
}

TEST_F(CopyFromTest, EndMarkerBeforeAnotherField) {
  Execute("CREATE TABLE pairs (a VARCHAR, b VARCHAR)");
  const auto path = WriteInput("copy_from_marker_fields.txt", "1\t2\n\\.\tx\n");
  CheckFailure(absl::StrCat("COPY pairs FROM ", path, " (FORMAT text)"),
               "end-of-copy marker is not alone on its line", "22P04",
               R"(COPY pairs, line 2, column a: "\.")");
}

TEST_F(CopyFromTest, LaterRangesIgnoreDataAndMarkersAfterTheFirstMarker) {
  Execute("SET threads = 1");
  Execute("CREATE TABLE marked (a VARCHAR)");
  constexpr size_t kRows = 400'000;
  std::string data;
  data.reserve(3 * kRows + 6);
  for (size_t row = 0; row < kRows; ++row) {
    data.append("a\n");
  }
  data.append("\\.\n");
  data.append(kRows, '\n');
  data.append("\\.\n");
  const auto path = WriteInput("copy_from_two_markers.txt", data);
  CheckRows(absl::StrCat("COPY marked FROM ", path, " (FORMAT text)"),
            {{400'000}});
}

TEST_F(CopyFromTest, OnErrorIgnoreOnlyNoticesSkippedRows) {
  Execute("CREATE TABLE numbers (a INTEGER)");
  const auto clean = absl::StrCat(
    "COPY numbers FROM ", WriteInput("copy_from_clean.txt", "1\n2\n"),
    " (FORMAT text, ON_ERROR IGNORE, RENDERING duckdb)");
  const auto mixed = absl::StrCat(
    "COPY numbers FROM ", WriteInput("copy_from_mixed.txt", "3\nx\n4\n"),
    " (FORMAT text, ON_ERROR IGNORE, RENDERING duckdb)");

  // Embedded connections already have a notice listener. The first COPY
  // must also work without one.
  auto& states = *_connection.context->registered_state;
  states.Remove(CopyNotices::NAME);
  CheckRows(clean, {{2}});
  const auto notices = std::make_shared<RecordedNotices>();
  states.Insert(CopyNotices::NAME, notices);
  CheckRows(clean, {{2}});
  EXPECT_TRUE(notices->messages.empty());
  CheckRows(mixed, {{2}});
  EXPECT_EQ(notices->messages,
            std::vector<std::string>{
              "1 row was skipped due to data type incompatibility"});
  states.Remove(CopyNotices::NAME);
  CheckRows("SELECT sum(a), count(*) FROM numbers", {{13, 6}});
}

TEST_F(CopyFromTest, RejectsInvalidUtf8BeforeUnescapingTextAndNumbers) {
  Execute("CREATE TABLE words (a INTEGER, b VARCHAR)");
  const auto check_invalid = [&](std::string_view name,
                                 std::string_view bytes) {
    CheckFailure(absl::StrCat("COPY words FROM ", WriteInput(name, bytes),
                              " (FORMAT text, RENDERING duckdb)"),
                 R"(invalid byte sequence for encoding "UTF8": 0xc3 0x5c)",
                 "22021");
  };
  check_invalid("copy_from_split_text.txt", "1\t\xC3\\\xA9\n");
  check_invalid("copy_from_split_number.txt", "1\xC3\\\xA9\tx\n");
  const auto escaped =
    WriteInput("copy_from_escaped_bytes.txt", "2\t\\xc3\\xa9\n");
  Execute(absl::StrCat("COPY words FROM ", escaped,
                       " (FORMAT text, RENDERING duckdb)"));
  CheckRows("SELECT b FROM words", {{"\xC3\xA9"}});
}

}  // namespace
