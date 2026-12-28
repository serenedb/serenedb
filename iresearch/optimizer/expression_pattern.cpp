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

#include "iresearch/optimizer/expression_pattern.hpp"

#include <absl/algorithm/container.h>

#include <memory>
#include <optional>

#include "iresearch/planner/expression/bound_aggregate_expression.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression/bound_conjunction_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {
namespace {

using Expressions = std::span<const std::unique_ptr<Expression>>;
using Patterns = std::span<const ExpressionPattern>;

Expressions ChildrenOf(const Expression& expr) {
  switch (expr.GetExpressionClass()) {
    case ExpressionClass::BOUND_FUNCTION:
      return downCast<BoundFunctionExpression>(expr).GetChildren();
    case ExpressionClass::BOUND_CONJUNCTION:
      return downCast<BoundConjunctionExpression>(expr).GetChildren();
    case ExpressionClass::BOUND_AGGREGATE:
      return downCast<BoundAggregateExpression>(expr).GetChildren();
    default:
      SDB_UNREACHABLE();
  }
}

std::string_view NameOf(const Expression& expr) {
  return expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION
           ? downCast<BoundFunctionExpression>(expr).Function().GetPrimaryName()
           : downCast<BoundAggregateExpression>(expr)
               .Function()
               .GetPrimaryName();
}

bool HasValue(const Expression& expr, ExpressionPattern::Is is) {
  switch (is) {
    using enum ExpressionPattern::Is;
    case Any:
      return true;
    case NotNull:
      return !downCast<BoundConstantExpression>(expr).GetValue().IsNull();
    case Foldable:
      return expr.GetExpressionClass() != ExpressionClass::BOUND_LAMBDA &&
             expr.IsFoldable();
    case Stable:
      return !expr.IsVolatile();
    case Cast:
      return BoundCastExpression::IsCast(expr);
  }
}

bool MatchFirst(Patterns patterns, Expressions children,
                ExpressionBindings& bindings) {
  for (size_t i = 0; i < patterns.size(); ++i) {
    if (!patterns[i].Match(*children[i], bindings)) {
      return false;
    }
  }
  return true;
}

std::optional<size_t> FindMatch(const ExpressionPattern& pattern,
                                Expressions children,
                                ExpressionBindings& bindings, size_t from,
                                std::optional<size_t> skip = std::nullopt) {
  const auto before = bindings.size();
  for (auto i = from; i < children.size(); ++i) {
    if (i == skip) {
      continue;
    }
    if (pattern.Match(*children[i], bindings)) {
      return i;
    }
    bindings.erase(bindings.begin() + static_cast<ptrdiff_t>(before),
                   bindings.end());
  }
  return std::nullopt;
}

bool MatchInAnyOrder(Patterns patterns, Expressions children,
                     ExpressionBindings& bindings) {
  SDB_ASSERT(patterns.size() == 1 || patterns.size() == 2);
  const auto before = bindings.size();
  const auto first = FindMatch(patterns[0], children, bindings, 0);
  if (!first || patterns.size() == 1) {
    return first.has_value();
  }
  if (FindMatch(patterns[1], children, bindings, 0, first)) {
    return true;
  }
  bindings.erase(bindings.begin() + static_cast<ptrdiff_t>(before),
                 bindings.end());
  return FindMatch(patterns[0], children, bindings, *first + 1) &&
         patterns[1].Match(*children[*first], bindings);
}

bool MatchChildren(const ExpressionPattern& pattern, const Expression& expr,
                   ExpressionBindings& bindings) {
  using enum ExpressionPattern::Children;
  if (pattern.match == Ignored) {
    return true;
  }
  const auto children = ChildrenOf(expr);
  const auto& patterns = pattern.children;
  const bool all = pattern.match == All || pattern.match == AllInAnyOrder;
  if (all ? children.size() != patterns.size()
          : children.size() < patterns.size()) {
    return false;
  }
  return pattern.match == All || pattern.match == First
           ? MatchFirst(patterns, children, bindings)
           : MatchInAnyOrder(patterns, children, bindings);
}

}  // namespace

bool TypePattern::Fits(const LogicalType& type) const {
  switch (is) {
    case Is::Any:
      return true;
    case Is::Id:
      return type.id() == id;
    case Is::Plain:
      return type == LogicalType{id};
    case Is::PlainInteger64:
      return type.IsIntegral() && type.id() != LogicalTypeId::HUGEINT &&
             type.id() != LogicalTypeId::UHUGEINT &&
             type == LogicalType{type.id()};
    case Is::Numeric:
      return type.IsNumeric();
    case Is::Integral:
      return type.IsIntegral();
  }
}

bool ExpressionPattern::Match(Expression& expr,
                              ExpressionBindings& bindings) const {
  return FitsClass(expr.GetExpressionClass()) &&
         FitsType(expr.GetExpressionType()) &&
         (functions.empty() ||
          absl::c_linear_search(functions, NameOf(expr))) &&
         MatchIndexed(expr, bindings);
}

bool ExpressionPattern::MatchIndexed(Expression& expr,
                                     ExpressionBindings& bindings) const {
  if (!type.Fits(expr.GetReturnType()) || !HasValue(expr, is)) {
    return false;
  }
  bindings.emplace_back(expr);
  return MatchChildren(*this, expr, bindings);
}

}  // namespace duckdb
