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

#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <memory>
#include <string>
#include <string_view>
#include <utility>

#include "iresearch/utils/serializer/binary_serializer.hpp"
#include "iresearch/utils/serializer/memory_stream.hpp"
#include "server/parser/parser.hpp"
#include "server/parser/statement/logical_plan.hpp"
#include "server/planner/operator/operator.hpp"
#include "server/planner/operator/type.hpp"
#include "server/planner/planner.hpp"
#include "server/session/connection.hpp"
#include "tests/server/check_result.hpp"
#include "tests/server/engine_context.hpp"
#include "tests/server/optimizer/optimizer_test_utils.hpp"

namespace duckdb {
namespace {

std::string SerializePlan(const LogicalOperator& op) {
  MemoryStream stream;
  BinarySerializer::Serialize(op, stream);
  return std::string{const_char_ptr_cast(stream.GetData()),
                     stream.GetPosition()};
}

TEST(StatementPlanTest, ReoptimizingCopiesPreservesDescriptionAndEmptyResults) {
  Connection con;
  for (const auto* sql :
       {"DESCRIBE SELECT 42", "SELECT * FROM (SELECT 42) q WHERE 1 > 2"}) {
    SCOPED_TRACE(sql);
    auto expected = con.Query(sql);
    expected->ThrowIfError();
    sdb::test::BeginStatement(*con.context);
    Planner planner{*con.context};
    planner.CreatePlan(std::move(con.ExtractStatements(sql).front()));
    planner.Optimize();
    planner.plan->ResolveOperatorTypes();
    const auto type = std::string_view{sql}.starts_with("DESCRIBE")
                        ? LogicalOperatorType::LOGICAL_CHUNK_GET
                        : LogicalOperatorType::LOGICAL_EMPTY_RESULT;
    ASSERT_TRUE(tests::FindOperator(*planner.plan, type));
    auto copy = planner.plan->Copy();
    ASSERT_TRUE(copy);
    copy->ResolveOperatorTypes();
    EXPECT_EQ(SerializePlan(*planner.plan), SerializePlan(*copy));
    planner.plan = std::move(copy);
    planner.Optimize();
    planner.plan->ResolveOperatorTypes();
    auto actual = con.Query(
      std::make_unique<LogicalPlanStatement>(std::move(planner.plan)));
    actual->ThrowIfError();
    test::CheckRows(*actual, *expected);
    con.Rollback();
  }
}

TEST(StatementPlanTest, CommandsAndWritesFromCopiedStatements) {
  Connection con;
  con.Query("CREATE TABLE postgres.public.copied_writes(foo INTEGER)")
    ->ThrowIfError();
  absl::Cleanup drop = [&] {
    con.Query("DROP TABLE postgres.public.copied_writes")->ThrowIfError();
  };
  sdb::test::BeginStatement(*con.context);
  absl::Cleanup rollback = [&] { con.Rollback(); };
  using enum LogicalOperatorType;
  const auto check = [&](const std::string& sql, LogicalOperatorType expected) {
    SCOPED_TRACE(sql);
    Parser parser{*con.context};
    parser.ParseQuery(sql);
    ASSERT_EQ(parser.statements.size(), 1);
    auto statement = parser.statements.front()->Copy();
    ASSERT_EQ(statement->ToString(), parser.statements.front()->ToString());
    Planner planner{*con.context};
    planner.CreatePlan(std::move(statement));
    planner.Optimize();
    auto* op = tests::FindOperator(*planner.plan, expected);
    ASSERT_TRUE(op);
    if (expected == LOGICAL_INSERT || expected == LOGICAL_UPDATE ||
        expected == LOGICAL_DELETE) {
      EXPECT_TRUE(SerializePlan(*op).contains("copied_writes"));
    } else {
      EXPECT_FALSE(op->SupportSerialization());
    }
  };
  check("SET memory_limit='10GB'", LOGICAL_SET);
  check("EXPLAIN SELECT 42", LOGICAL_EXPLAIN);
  for (const auto* prefix : {"", "postgres.public."}) {
    check(absl::StrCat("CREATE TABLE ", prefix, "copied_new(foo INTEGER)"),
          LOGICAL_COMMAND);
    check(absl::StrCat("INSERT INTO ", prefix, "copied_writes VALUES(1)"),
          LOGICAL_INSERT);
    check(absl::StrCat("UPDATE ", prefix, "copied_writes SET foo=42"),
          LOGICAL_UPDATE);
    check(absl::StrCat("DELETE FROM ", prefix, "copied_writes"),
          LOGICAL_DELETE);
  }
  check("ALTER TABLE copied_writes ADD COLUMN bar INTEGER", LOGICAL_COMMAND);
  check("DROP TABLE copied_writes", LOGICAL_COMMAND);
}

}  // namespace
}  // namespace duckdb
