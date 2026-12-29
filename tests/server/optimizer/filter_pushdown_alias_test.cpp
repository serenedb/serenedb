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

#include <absl/strings/match.h>
#include <gtest/gtest.h>

#include <memory>
#include <string>
#include <utility>

#include "iresearch/utils/string/util.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/table_function.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/operator/get.hpp"
#include "server/session/connection.hpp"
#include "tests/server/test_functions.hpp"

namespace duckdb {
namespace {
namespace {

struct BindData : public TableFunctionData {
  mutable std::string alias;
  std::unique_ptr<FunctionData> Copy() const final {
    auto out = std::make_unique<BindData>();
    out->alias = alias;
    return out;
  }
};

}  // namespace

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
  tf.to_string = [](auto& input) {
    InsertionOrderPreservingMap<std::string> result;
    result["FilterAlias"] =
      irs::utils::downCast<BindData>(*input.bind_data).alias;
    return result;
  };

  loader.AddFunction(std::move(tf));
}
SDB_TEST_FUNCTIONS kAliasInspect{"AliasInspect", &RegisterAliasInspect};

TEST(FilterPushdownAliasTest,
     FilterPushdownRewritesBoundColumnRefAliasToTheScanColumnName) {
  Connection con;

  con.Query("SET explain_output='optimized_only'")->ThrowIfError();
  auto result = con.Query(
    "EXPLAIN SELECT * FROM (SELECT col AS other FROM alias_inspect()) sub "
    "WHERE other IS NOT NULL");
  result->ThrowIfError();

  std::string explain;
  for (idx_t row = 0; row < result->RowCount(); row++) {
    for (idx_t col = 0; col < result->ColumnCount(); col++) {
      explain += result->Collection().GetValue(col, row).ToString();
    }
  }
  ASSERT_TRUE(absl::StrContains(explain, "FilterAlias: col"));
}

}  // namespace
}  // namespace duckdb
