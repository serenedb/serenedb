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

#include <string>
#include <string_view>

#include "server/parser/parser.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using duckdb::QueryCompleteness;

constexpr std::string_view kFunction =
  "CREATE FUNCTION f(n INTEGER) RETURNS INTEGER LANGUAGE sql BEGIN ATOMIC ";

QueryCompleteness Check(std::string_view query) {
  return duckdb::Parser::GetBuiltinParser().CheckCompleteness(query);
}

TEST(QueryCompletenessTest, TerminatedStatementsAreComplete) {
  for (const std::string_view query : {
         "SELECT 1;",
         "SELECT 1; SELECT 2;",
         ";",
         "SELECT 1;;",
         "SELECT 1; -- trailing comment",
         "SELECT 1; -- it's a comment; still",
         "SELECT 1; /* trailing comment */",
         "/* a /* nested; */ comment */ SELECT 1;",
         "SELECT 'a;b';",
         "SELECT E'it\\'s;';",
         "SELECT $$a;b$$;",
         "SELECT $end$c; d$end$;",
         "SELECT \"a;b\" FROM tbl;",
         "SELECT\xc2\xa0 1;",
         "SELECT 5 BETWEEN $a\xc2\xa0"
         "AND\xc2\xa0$b;",
         "BEGIN;",
         "BEGIN TRANSACTION;",
         "END;",
       }) {
    EXPECT_EQ(QueryCompleteness::Complete, Check(query)) << query;
  }
}

TEST(QueryCompletenessTest, TextWithoutATerminatorIsIncomplete) {
  for (const std::string_view query : {
         "",
         "   \n",
         "SELECT 1",
         "SELECT 1; SELECT 2",
         "SELECT 1 -- comment;",
         "SELECT 1 /* comment; */",
         "-- comment;",
       }) {
    EXPECT_EQ(QueryCompleteness::Incomplete, Check(query)) << query;
  }
}

TEST(QueryCompletenessTest, OpenLiteralsAndCommentsAreUnterminated) {
  for (const std::string_view query : {
         "SELECT 'a;",
         "SELECT E'a\\';",
         "SELECT \"a;",
         "SELECT $$a;",
         "SELECT $tag$a;$other$;",
         "SELECT 1; /* open;",
         "SELECT 1; /* a /* nested */ comment;",
       }) {
    EXPECT_EQ(QueryCompleteness::Unterminated, Check(query)) << query;
  }
}

TEST(QueryCompletenessTest, AFunctionBodyIsPartOfItsStatement) {
  for (const std::string_view body : {
         "",
         "SELECT n + 1",
         "SELECT n + 1;",
         "SELECT n + 1; END",
         "SELECT CASE WHEN n > 0 THEN 1 END;",
         "SELECT 'END;';",
       }) {
    const auto query = absl::StrCat(kFunction, body);
    EXPECT_EQ(QueryCompleteness::Incomplete, Check(query)) << query;
    EXPECT_EQ(QueryCompleteness::Incomplete,
              Check(absl::StrCat("SELECT 1; ", query)))
      << query;
  }
  EXPECT_EQ(QueryCompleteness::Unterminated,
            Check(absl::StrCat(kFunction, "SELECT 'END;")));
  EXPECT_EQ(QueryCompleteness::Complete,
            Check(absl::StrCat(kFunction, "SELECT n + 1; END;")));
  EXPECT_EQ(QueryCompleteness::Complete,
            Check(absl::StrCat(kFunction, "SELECT n + 1 END; SELECT f(1);")));
}

TEST(QueryCompletenessTest, WhatMoreInputCannotRepairIsComplete) {
  for (const std::string_view query : {
         "SELEC 1;",
         "SELECT FROM WHERE;",
         "SELECT (1;",
         "SELECT 1; SELEC 2;",
         "SELECT '\xff\xff';",
         "SELECT \"\";",
         "SELECT \"\"",
         "SELECT 1e2e3;",
         "SELECT 0x;",
         "SELECT 0x",
       }) {
    EXPECT_EQ(QueryCompleteness::Complete, Check(query)) << query;
  }
  EXPECT_EQ(QueryCompleteness::Complete,
            Check(absl::StrCat(kFunction, "SELEC n;")));
  EXPECT_EQ(QueryCompleteness::Complete,
            Check(absl::StrCat("SELECT ", std::string(200000, '('), "1;")));
}

}  // namespace
