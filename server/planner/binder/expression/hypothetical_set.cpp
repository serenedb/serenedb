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

#include <memory>
#include <utility>
#include <vector>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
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

Parsed Compare(ExpressionType comparison, const ParsedExpression& key,
               const ParsedExpression& value) {
  return std::make_unique<ComparisonExpression>(comparison, key.Copy(),
                                                value.Copy());
}

Parsed Either(Parsed left, Parsed right) {
  if (!left) {
    return right;
  }
  return std::make_unique<ConjunctionExpression>(
    ExpressionType::CONJUNCTION_OR, std::move(left), std::move(right));
}

Parsed SortsBefore(const ParsedExpression& key, const ParsedExpression& value,
                   SortOrder order) {
  const bool nulls_first = order.nulls == OrderByNullType::NULLS_FIRST;
  const auto& null = nulls_first ? key : value;
  const auto& other = nulls_first ? value : key;
  return Either(Compare(order.type == OrderType::DESCENDING
                          ? ExpressionType::COMPARE_GREATERTHAN
                          : ExpressionType::COMPARE_LESSTHAN,
                        key, value),
                ConjunctionExpression::Conjoin(
                  std::make_unique<OperatorExpression>(
                    ExpressionType::OPERATOR_IS_NULL, null.Copy()),
                  std::make_unique<OperatorExpression>(
                    ExpressionType::OPERATOR_IS_NOT_NULL, other.Copy())));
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

  Parsed before;
  Parsed ties;
  std::vector<Parsed> keys;
  keys.reserve(orders.size());
  std::unique_ptr<irs::pg::SqlErrorData> error;
  for (idx_t i = 0; i < orders.size(); ++i) {
    const auto& key = *orders[i].expression;
    const auto& value = arguments[i].GetExpression();
    if (auto direct = value.Copy(); !BindChild(direct, depth, error)) {
      return BindResult(std::move(error));
    }
    before = Either(std::move(before),
                    ConjunctionExpression::Conjoin(
                      ties ? ties->Copy() : nullptr,
                      SortsBefore(key, value, binder.ResolveOrder(orders[i]))));
    ties = ConjunctionExpression::Conjoin(
      std::move(ties),
      Compare(ExpressionType::COMPARE_NOT_DISTINCT_FROM, key, value));
    keys.push_back(key.Copy());
  }

  if (name == "cume_dist") {
    before = Either(std::move(before), std::move(ties));
  }

  auto& filter = function.FilterMutable();
  std::vector<Parsed> places;
  places.push_back(filter
                     ? std::move(filter)
                     : ConstantExpression::FromValue(Value::BOOLEAN(true)));
  places.push_back(std::move(before));
  if (name == "dense_rank") {
    const bool counts_null =
      binder.ResolveOrder(orders.front()).nulls == OrderByNullType::NULLS_FIRST;
    places.push_back(
      keys.size() == 1 && !counts_null
        ? std::move(keys.front())
        : FunctionExpression::Builtin(Identifier{"row"}, std::move(keys)));
  }
  auto place = FunctionExpression::Builtin(
    Identifier{absl::StrCat("__internal_", name)}, std::move(places),
    sdb::catalog::Kind::Function);
  place->SetAlias(function.GetAlias());
  place->SetQueryLocation(function.GetQueryLocation());
  expr_ptr = std::move(place);
  return BindExpression(expr_ptr, depth);
}

}  // namespace duckdb
