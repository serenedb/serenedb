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
#include <utility>

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/types/oids.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/scalar_function.hpp"
#include "server/function/set.hpp"
#include "server/parser/statement/logical_plan.hpp"
#include "server/planner/operator/get.hpp"
#include "server/planner/planner.hpp"
#include "server/session/connection.hpp"
#include "tests/server/engine_context.hpp"
#include "tests/server/optimizer/optimizer_test_utils.hpp"
#include "tests/server/test_functions.hpp"

namespace duckdb {
namespace {

void RegisterQualifiedOverloads(BuiltinFunctions& loader) {
  auto other = loader.InSchema(
    static_cast<sdb::catalog::Oid>(irs::pg::kPgInformationSchema));
  TableFunctionSet overloaded{"qualified_range"};
  for (const auto& source :
       loader.GetTableFunction("range").functions.functions) {
    const auto& signature = source->GetSignature();
    if (signature.GetParameterCount() > 2 ||
        signature.GetParameter(0).GetType() != LogicalType::BIGINT) {
      continue;
    }
    overloaded.AddFunction(source);
    auto incremental = *source;
    incremental.SetName("qualified_range");
    loader.AddFunction(std::move(incremental));
  }
  other.AddFunction(std::move(overloaded));
  other.AddFunction(
    ScalarFunction{"in_other_schema",
                   {},
                   LogicalType::INTEGER,
                   [](DataChunk& args, ExpressionState&, Vector& result) {
                     result.Reference(Value::INTEGER(42), count_t(args.size()));
                   }});
  loader.AddFunction(
    ScalarFunction{"in_default_schema",
                   {},
                   LogicalType::INTEGER,
                   [](DataChunk& args, ExpressionState&, Vector& result) {
                     result.Reference(Value::INTEGER(7), count_t(args.size()));
                   }});
}

SDB_TEST_FUNCTIONS kQualifiedOverloads{"qualified overloads",
                                       &RegisterQualifiedOverloads};

TEST(QualifiedOverloadTest,
     SchemaScopedRegistrationLeavesTheDefaultLoaderUnchanged) {
  Connection con;
  EXPECT_TRUE(con.Query("SELECT in_other_schema()")->HasError());
  EXPECT_TRUE(con.Query("SELECT pg_catalog.in_other_schema()")->HasError());
  EXPECT_TRUE(
    con.Query("SELECT information_schema.in_default_schema()")->HasError());
  con.Query("SET search_path = information_schema, pg_catalog")->ThrowIfError();
  auto result = con.Query(
    "SELECT in_other_schema(), information_schema.in_other_schema(), "
    "in_default_schema()");
  result->ThrowIfError();
  EXPECT_EQ(result->Collection().GetValue(0, 0), Value::INTEGER(42));
  EXPECT_EQ(result->Collection().GetValue(1, 0), Value::INTEGER(42));
  EXPECT_EQ(result->Collection().GetValue(2, 0), Value::INTEGER(7));
}

TEST(QualifiedOverloadTest, AShadowingMacroDoesNotChangeTheCopiedScan) {
  Connection con;
  con.Query("CREATE SCHEMA range_shadow")->ThrowIfError();
  absl::Cleanup drop = [&] {
    con.Query("DROP SCHEMA range_shadow CASCADE")->ThrowIfError();
  };
  con.Query("CREATE MACRO range_shadow.qualified_range(x) AS TABLE SELECT 99")
    ->ThrowIfError();
  con.Query("SET search_path = range_shadow, pg_catalog")->ThrowIfError();
  sdb::test::BeginStatement(*con.context);
  absl::Cleanup rollback = [&] { con.Rollback(); };
  auto shadow =
    tests::PlanQuery(*con.context, "SELECT * FROM qualified_range(2)");
  ASSERT_TRUE(shadow);
  EXPECT_TRUE(
    tests::FindOperator(*shadow, LogicalOperatorType::LOGICAL_DUMMY_SCAN));
  EXPECT_FALSE(tests::FindOperator(*shadow, LogicalOperatorType::LOGICAL_GET));
  for (const auto* schema : {"pg_catalog", "information_schema"}) {
    for (const int first : {0, 2}) {
      auto sql = absl::StrCat("SELECT * FROM ", schema, ".qualified_range(",
                              first == 0 ? "2" : "2,4", ")");
      SCOPED_TRACE(sql);
      Planner planner{*con.context};
      planner.CreatePlan(std::move(con.ExtractStatements(sql).front()));
      planner.Optimize();
      auto plan = std::move(planner.plan);
      auto copy = plan->Copy();
      ASSERT_TRUE(copy);
      for (auto* current : {&plan, &copy}) {
        auto* scan =
          tests::FindOperator(**current, LogicalOperatorType::LOGICAL_GET);
        ASSERT_TRUE(scan);
        const auto& function = downCast<LogicalGet>(*scan).function;
        EXPECT_EQ(function.GetName(), "qualified_range");
        EXPECT_EQ(function.GetDefinition()->GetName(), "qualified_range");
        auto renamed = function;
        renamed.SetName("new_range");
        EXPECT_EQ(renamed.GetName(), "new_range");
        EXPECT_EQ(renamed.GetDefinition()->GetName(), "qualified_range");
        (*current)->ResolveOperatorTypes();
        auto result = con.Query(
          std::make_unique<LogicalPlanStatement>(std::move(*current)));
        result->ThrowIfError();
        ASSERT_EQ(result->RowCount(), 2);
        EXPECT_EQ(result->Collection().GetValue(0, 0), Value::BIGINT(first));
        EXPECT_EQ(result->Collection().GetValue(0, 1),
                  Value::BIGINT(first + 1));
      }
    }
  }
}

}  // namespace
}  // namespace duckdb
