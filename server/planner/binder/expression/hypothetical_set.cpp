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
#include <utility>
#include <vector>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/parser/expression/case.hpp"
#include "server/parser/expression/cast.hpp"
#include "server/parser/expression/comparison.hpp"
#include "server/parser/expression/conjunction.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/expression/operator.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/expression_binder.hpp"

namespace duckdb {
namespace {

using Parsed = std::unique_ptr<ParsedExpression>;

Parsed Join(ExpressionType type, Parsed left, Parsed right) {
  return std::make_unique<ConjunctionExpression>(type, std::move(left),
                                                 std::move(right));
}

Parsed SortsBefore(const ParsedExpression& key,
                   const ParsedExpression& argument, SortOrder order) {
  const bool nulls_first = order.nulls == OrderByNullType::NULLS_FIRST;
  const auto& null = nulls_first ? key : argument;
  const auto& value = nulls_first ? argument : key;
  return Join(
    ExpressionType::CONJUNCTION_OR,
    std::make_unique<ComparisonExpression>(
      order.type == OrderType::DESCENDING ? ExpressionType::COMPARE_GREATERTHAN
                                          : ExpressionType::COMPARE_LESSTHAN,
      key.Copy(), argument.Copy()),
    Join(ExpressionType::CONJUNCTION_AND,
         std::make_unique<OperatorExpression>(ExpressionType::OPERATOR_IS_NULL,
                                              null.Copy()),
         std::make_unique<OperatorExpression>(
           ExpressionType::OPERATOR_IS_NOT_NULL, value.Copy())));
}

Parsed Ties(const ParsedExpression& key, const ParsedExpression& argument) {
  return std::make_unique<ComparisonExpression>(
    ExpressionType::COMPARE_NOT_DISTINCT_FROM, key.Copy(), argument.Copy());
}

Parsed Count(Parsed filter, Parsed distinct = nullptr) {
  std::vector<Parsed> arguments;
  if (distinct) {
    arguments.push_back(std::move(distinct));
  }
  auto count = FunctionExpression::Builtin(
    Identifier{arguments.empty() ? "count_star" : "count"},
    std::move(arguments), sdb::catalog::Kind::Aggregate);
  count->DistinctMutable() = !count->GetArguments().empty();
  count->FilterMutable() = std::move(filter);
  return count;
}

Parsed Operator(std::string_view symbol, Parsed left, Parsed right) {
  std::vector<Parsed> operands;
  operands.push_back(std::move(left));
  operands.push_back(std::move(right));
  return FunctionExpression::OfOperator(symbol, std::move(operands));
}

Parsed AndOneMore(Parsed count) {
  return Operator("+", std::move(count),
                  ConstantExpression::FromValue(Value::BIGINT(1)));
}

Parsed AsDouble(Parsed value) {
  return std::make_unique<CastExpression>(LogicalType::DOUBLE,
                                          std::move(value));
}

Parsed ShareOf(Parsed condition, Parsed filter) {
  auto one = std::make_unique<CaseExpression>();
  one->CaseChecksMutable().push_back({
    .when_expr = std::move(condition),
    .then_expr = ConstantExpression::FromValue(Value::DOUBLE(1)),
  });
  one->ElseMutable() = ConstantExpression::FromValue(Value::DOUBLE(0));
  std::vector<Parsed> arguments;
  arguments.push_back(std::move(one));
  auto average = FunctionExpression::Builtin(
    Identifier{"avg"}, std::move(arguments), sdb::catalog::Kind::Aggregate);
  average->FilterMutable() = std::move(filter);
  std::vector<Parsed> values;
  values.push_back(std::move(average));
  values.push_back(ConstantExpression::FromValue(Value::DOUBLE(0)));
  return std::make_unique<OperatorExpression>(ExpressionType::OPERATOR_COALESCE,
                                              std::move(values));
}

}  // namespace

BindResult ExpressionBinder::BindHypotheticalSet(
  FunctionExpression& function, idx_t depth,
  std::unique_ptr<ParsedExpression>& expr_ptr) {
  const auto& name = function.FunctionName();
  const auto& arguments = function.GetArguments();
  const auto& orders = function.OrderBy()->orders;
  if (arguments.size() != orders.size()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
      ERR_MSG("function ", name,
              " takes one argument for each expression it "
              "is ordered by"),
      ERR_HINT("To use the hypothetical-set aggregate ", name,
               ", the number of hypothetical direct arguments (here ",
               arguments.size(),
               ") must match the number of ordering columns (here ",
               orders.size(), ")."));
  }
  if (function.Distinct() || function.ExportState()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG(function.Distinct() ? "DISTINCT" : "EXPORT_STATE",
                            " is not supported for ", name));
  }
  std::unique_ptr<irs::pg::SqlErrorData> error;
  for (const auto& argument : arguments) {
    auto direct = argument.GetExpression().Copy();
    if (!BindChild(direct, depth, error)) {
      return BindResult(std::move(error));
    }
  }

  const bool or_ties = name == "cume_dist";
  Parsed before;
  for (idx_t i = orders.size(); i-- > 0;) {
    const auto& key = *orders[i].expression;
    const auto& argument = arguments[i].GetExpression();
    auto rest = before    ? Join(ExpressionType::CONJUNCTION_AND,
                                 Ties(key, argument), std::move(before))
                : or_ties ? Ties(key, argument)
                          : nullptr;
    before = SortsBefore(key, argument, binder.ResolveOrder(orders[i]));
    if (rest) {
      before = Join(ExpressionType::CONJUNCTION_OR, std::move(before),
                    std::move(rest));
    }
  }
  const auto rows = [&] {
    return function.Filter() ? function.Filter()->Copy() : nullptr;
  };

  Parsed result;
  if (name == "percent_rank") {
    result = ShareOf(std::move(before), rows());
  } else {
    before = ConjunctionExpression::Conjoin(rows(), std::move(before));
    if (name == "dense_rank") {
      Parsed key;
      if (orders.size() == 1 &&
          binder.ResolveOrder(orders[0]).nulls == OrderByNullType::NULLS_LAST) {
        key = orders[0].expression->Copy();
      } else {
        std::vector<Parsed> keys;
        for (const auto& order : orders) {
          keys.push_back(order.expression->Copy());
        }
        key = FunctionExpression::Builtin(Identifier{"row"}, std::move(keys));
      }
      result = AndOneMore(Count(std::move(before), std::move(key)));
    } else {
      result = AndOneMore(Count(std::move(before)));
      if (or_ties) {
        result = Operator("/", AsDouble(std::move(result)),
                          AsDouble(AndOneMore(Count(rows()))));
      }
    }
  }
  result->SetAlias(function.GetAlias());
  result->SetQueryLocation(function.GetQueryLocation());
  expr_ptr = std::move(result);
  return BindExpression(expr_ptr, depth);
}

}  // namespace duckdb
