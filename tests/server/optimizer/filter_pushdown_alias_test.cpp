////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include <gtest/gtest.h>

#include <memory>
#include <string>
#include <utility>

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/table_function.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/operator/get.hpp"
#include "server/session/connection.hpp"
#include "tests/server/optimizer/optimizer_test_utils.hpp"
#include "tests/server/test_functions.hpp"

namespace duckdb {
namespace {

struct BindData : public TableFunctionData {
  mutable std::string alias;
  std::unique_ptr<FunctionData> Copy() const final {
    auto out = std::make_unique<BindData>();
    out->alias = alias;
    return out;
  }
};

void RegisterAliasInspect(BuiltinFunctions& loader) {
  TableFunction tf(
    "alias_inspect", {},
    [](auto&, auto&, auto& out) { out.SetChildCardinality(0); },
    [](auto&, auto&, auto& types,
       auto& names) -> std::unique_ptr<FunctionData> {
      types.emplace_back(LogicalType::INTEGER);
      names.emplace_back("col");
      return std::make_unique<BindData>();
    },
    [](auto&, auto&) -> std::unique_ptr<GlobalTableFunctionState> {
      return {};
    });

  tf.pushdown_complex_filter = [](auto&, auto& get, auto* bind_data_p,
                                  auto& filters) {
    auto& data = irs::utils::downCast<BindData>(*bind_data_p);
    for (auto& expr : filters) {
      ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
        expr, [&](auto& ref, auto&) {
          if (ref.Binding().table_index == get.table_index &&
              data.alias.empty()) {
            data.alias = ref.GetAlias().GetIdentifierName();
          }
        });
    }
  };

  loader.AddFunction(std::move(tf));
}
SDB_TEST_FUNCTIONS kAliasInspect{"AliasInspect", &RegisterAliasInspect};

TEST(FilterPushdownAliasTest,
     FilterPushdownRewritesBoundColumnRefAliasToTheScanColumnName) {
  Connection con;

  auto plan = con.context->ExtractPlan(
    "SELECT * FROM (SELECT col AS other FROM alias_inspect()) sub "
    "WHERE other IS NOT NULL");
  ASSERT_TRUE(plan);
  auto* scan = tests::FindOperator(*plan, LogicalOperatorType::LOGICAL_GET);
  ASSERT_TRUE(scan);
  const auto& get = irs::utils::downCast<LogicalGet>(*scan);
  ASSERT_TRUE(get.bind_data);
  EXPECT_EQ(irs::utils::downCast<BindData>(*get.bind_data).alias, "col");
}

}  // namespace
}  // namespace duckdb
