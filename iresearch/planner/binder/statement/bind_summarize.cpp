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

#include <memory>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/parser/expression/case_expression.hpp"
#include "iresearch/parser/expression/cast_expression.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/comparison_expression.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/statement/select_statement.hpp"
#include "iresearch/parser/tableref/bound_ref_wrapper.hpp"
#include "iresearch/parser/tableref/showref.hpp"
#include "iresearch/parser/tableref/subqueryref.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/table_binding.hpp"

namespace duckdb {
namespace {

using Expressions = std::vector<std::unique_ptr<ParsedExpression>>;

template<typename... Arguments>
std::unique_ptr<ParsedExpression> MakeCall(std::string_view name,
                                           sdb::catalog::Kind kind,
                                           Arguments&&... arguments) {
  Expressions list;
  list.reserve(sizeof...(arguments));
  (list.push_back(std::forward<Arguments>(arguments)), ...);
  return FunctionExpression::Builtin(Identifier{name}, std::move(list), kind);
}

std::unique_ptr<ParsedExpression> Cast(
  const LogicalType& type, std::unique_ptr<ParsedExpression> value) {
  return std::make_unique<CastExpression>(type, std::move(value));
}

std::unique_ptr<ParsedExpression> Aggregate(std::string_view name,
                                            const Identifier& column) {
  return MakeCall(name, sdb::catalog::Kind::Aggregate,
                  std::make_unique<ColumnRefExpression>(column));
}

std::unique_ptr<ParsedExpression> Quantile(const Identifier& column,
                                           float fraction) {
  return Cast(LogicalType::VARCHAR,
              MakeCall("approx_quantile", sdb::catalog::Kind::Aggregate,
                       std::make_unique<ColumnRefExpression>(column),
                       ConstantExpression::FromValue(Value::FLOAT(fraction))));
}

std::unique_ptr<ParsedExpression> Rows() {
  return MakeCall("count_star", sdb::catalog::Kind::Aggregate);
}

std::unique_ptr<ParsedExpression> NullPercentage(const Identifier& column) {
  using sdb::catalog::Kind;
  auto filled = MakeCall("/", Kind::ScalarFunction,
                         Cast(LogicalType::DOUBLE, Aggregate("count", column)),
                         Cast(LogicalType::DOUBLE, Rows()));
  auto percentage =
    MakeCall("*", Kind::ScalarFunction,
             MakeCall("-", Kind::ScalarFunction,
                      ConstantExpression::FromValue(Value::DOUBLE(1)),
                      std::move(filled)),
             ConstantExpression::FromValue(Value::DOUBLE(100)));

  auto result = std::make_unique<CaseExpression>();
  result->CaseChecksMutable().push_back({
    .when_expr = std::make_unique<ComparisonExpression>(
      ExpressionType::COMPARE_GREATERTHAN, Rows(),
      ConstantExpression::FromValue(Value::BIGINT(0))),
    .then_expr = std::move(percentage),
  });
  result->ElseMutable() = ConstantExpression::Null();
  return Cast(LogicalType::DECIMAL(9, 2), std::move(result));
}

}  // namespace

BoundStatement Binder::BindSummarize(ShowRef& ref) {
  SubqueryRef table{std::make_unique<SelectStatement>(std::move(ref.query)),
                    "summarize_tbl"};
  auto binder = CreateBinder(context, this);
  auto plan = binder->Bind(static_cast<TableRef&>(table));
  const auto& binding = *binder->bind_context.GetBindingsList().front();

  struct Output {
    std::string_view name;
    Expressions values;
  };
  Output outputs[]{
    {"column_name"},   {"column_type"}, {"min"},   {"max"},
    {"approx_unique"}, {"avg"},         {"std"},   {"q25"},
    {"q50"},           {"q75"},         {"count"}, {"null_percentage"},
  };
  for (idx_t i = 0; i < binding.GetColumnCount(); ++i) {
    const auto& column = binding.GetColumnNames()[i];
    const auto& type = binding.GetColumnTypes()[i];
    const bool has_mean = type.IsNumeric() || type.IsTemporal();
    const auto text = [](std::unique_ptr<ParsedExpression> value) {
      return Cast(LogicalType::VARCHAR, std::move(value));
    };
    const auto quantile = [&](float fraction) {
      return has_mean ? Quantile(column, fraction) : ConstantExpression::Null();
    };
    auto* output = outputs;
    const auto add = [&](std::unique_ptr<ParsedExpression> value) {
      (output++)->values.push_back(std::move(value));
    };
    add(ConstantExpression::String(
      binding.GetColumnDisplayNames()[i].GetIdentifierName()));
    add(ConstantExpression::String(type.ToString()));
    add(text(Aggregate("min", column)));
    add(text(Aggregate("max", column)));
    add(Cast(LogicalType::BIGINT,
             text(Aggregate("approx_count_distinct", column))));
    add(has_mean ? text(Aggregate("avg", column)) : ConstantExpression::Null());
    add(type.IsNumeric() ? text(Aggregate("stddev", column))
                         : ConstantExpression::Null());
    add(quantile(0.25F));
    add(quantile(0.50F));
    add(quantile(0.75F));
    add(Rows());
    add(NullPercentage(column));
  }

  auto select = std::make_unique<SelectNode>();
  select->select_list.reserve(std::size(outputs));
  for (auto& [name, values] : outputs) {
    auto unnest =
      MakeCall("unnest", sdb::catalog::Kind::None,
               FunctionExpression::Builtin("list_value", std::move(values)));
    unnest->SetAlias(Identifier{name});
    select->select_list.push_back(std::move(unnest));
  }
  MoveCorrelatedExpressions(*binder);
  select->from_table =
    std::make_unique<BoundRefWrapper>(std::move(plan), std::move(binder));

  SubqueryRef summary{std::make_unique<SelectStatement>(std::move(select))};
  return Bind(summary);
}

}  // namespace duckdb
