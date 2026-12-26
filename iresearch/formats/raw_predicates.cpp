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

#include "iresearch/formats/raw_predicates.hpp"

#include <algorithm>

#include "iresearch/common/operator/comparison_operators.hpp"
#include "iresearch/function/scalar/like_matcher.hpp"
#include "iresearch/planner/expression/bound_comparison_expression.hpp"
#include "iresearch/planner/expression/bound_conjunction_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression/bound_operator_expression.hpp"
#include "iresearch/planner/filter/expression_filter.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "re2/literal_finder.h"

namespace duckdb {
namespace {

bool IsStringColumnRef(const Expression& expr) {
  return ExpressionFilter::IsSimpleFilterColumnRef(expr) &&
         expr.GetReturnType().id() == LogicalTypeId::VARCHAR &&
         !expr.GetReturnType().IsNamed();
}

const std::string* StringConstant(const Expression& expr) {
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
    return nullptr;
  }
  auto& value = downCast<BoundConstantExpression>(expr).GetValue();
  if (value.IsNull() || value.type().id() != LogicalTypeId::VARCHAR) {
    return nullptr;
  }
  return &StringValue::Get(value);
}

bool RawCompare(ExpressionType type, std::string_view field,
                const std::string& constant) {
  const string_t left(field.data(), UnsafeNumericCast<uint32_t>(field.size()));
  const string_t right(constant.data(),
                       UnsafeNumericCast<uint32_t>(constant.size()));
  switch (type) {
    case ExpressionType::COMPARE_EQUAL:
      return Equals::Operation(left, right);
    case ExpressionType::COMPARE_NOTEQUAL:
      return NotEquals::Operation(left, right);
    case ExpressionType::COMPARE_LESSTHAN:
      return LessThan::Operation(left, right);
    case ExpressionType::COMPARE_LESSTHANOREQUALTO:
      return LessThanEquals::Operation(left, right);
    case ExpressionType::COMPARE_GREATERTHAN:
      return GreaterThan::Operation(left, right);
    default:
      return GreaterThanEquals::Operation(left, right);
  }
}

}  // namespace

bool CollectRawPattern(const Expression& expr, bool negated,
                       std::vector<RawPredicate>& out) {
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
    return false;
  }
  auto& function = downCast<BoundFunctionExpression>(expr);
  auto& children = function.GetChildren();
  if (children.size() != 2 || !IsStringColumnRef(*children[0])) {
    return false;
  }
  auto pattern = StringConstant(*children[1]);
  if (!pattern) {
    return false;
  }
  auto& name = function.Function().GetName();
  RawPredicate predicate{.kind = negated ? RawPredicateKind::NOT_LIKE
                                         : RawPredicateKind::LIKE};
  if (name == "prefix" || name == "starts_with" || name == "^@") {
    predicate.anchored_start = true;
    predicate.values.push_back(*pattern);
  } else if (name == "suffix" || name == "ends_with") {
    predicate.anchored_end = true;
    predicate.values.push_back(*pattern);
  } else if (name == "contains") {
    predicate.values.push_back(*pattern);
  } else if (name == "~~" || name == "!~~") {
    std::shared_ptr<const LikeMatcher> like =
      LikeMatcher::CreateLiteralMatcher(*pattern, true, '\\');
    if (!like) {
      return false;
    }
    if (name == "!~~") {
      predicate.kind =
        negated ? RawPredicateKind::LIKE : RawPredicateKind::NOT_LIKE;
    }
    predicate.anchored_start = like->AnchoredStart();
    predicate.anchored_end = like->AnchoredEnd();
    for (auto& segment : like->Segments()) {
      predicate.values.push_back(segment.pattern);
    }
    predicate.like = std::move(like);
    out.push_back(std::move(predicate));
    return true;
  } else {
    return false;
  }
  predicate.like = LikeMatcher::CreateSegments(
    predicate.values, predicate.anchored_start, predicate.anchored_end);
  out.push_back(std::move(predicate));
  return true;
}

bool CollectRawPredicates(const Expression& expr, bool string_column,
                          std::vector<RawPredicate>& out) {
  switch (expr.GetExpressionClass()) {
    case ExpressionClass::BOUND_CONJUNCTION: {
      if (expr.GetExpressionType() != ExpressionType::CONJUNCTION_AND) {
        return false;
      }
      for (auto& child :
           downCast<BoundConjunctionExpression>(expr).GetChildren()) {
        if (!CollectRawPredicates(*child, string_column, out)) {
          return false;
        }
      }
      return true;
    }
    case ExpressionClass::BOUND_OPERATOR: {
      auto& op = downCast<BoundOperatorExpression>(expr);
      const auto type = op.GetExpressionType();
      auto& children = op.GetChildren();
      if (type == ExpressionType::OPERATOR_NOT) {
        return string_column && children.size() == 1 &&
               CollectRawPattern(*children[0], true, out);
      }
      if (children.empty() ||
          !ExpressionFilter::IsSimpleFilterColumnRef(*children[0])) {
        return false;
      }
      if (type == ExpressionType::OPERATOR_IS_NULL ||
          type == ExpressionType::OPERATOR_IS_NOT_NULL) {
        out.push_back({.kind = type == ExpressionType::OPERATOR_IS_NULL
                                 ? RawPredicateKind::IS_NULL
                                 : RawPredicateKind::IS_NOT_NULL});
        return true;
      }
      return false;
    }
    case ExpressionClass::BOUND_FUNCTION: {
      if (!string_column) {
        return false;
      }
      auto& function = downCast<BoundFunctionExpression>(expr);
      auto type = function.GetExpressionType();
      if (type == ExpressionType::BOUND_FUNCTION) {
        return CollectRawPattern(function, false, out);
      }
      if (!BoundComparisonExpression::IsComparison(type) ||
          type == ExpressionType::COMPARE_DISTINCT_FROM ||
          type == ExpressionType::COMPARE_NOT_DISTINCT_FROM) {
        return false;
      }
      auto constant =
        ExpressionFilter::TryGetColumnConstantComparison(function, type);
      if (!constant) {
        return false;
      }
      auto& value = constant->GetValue();
      if (value.IsNull() || value.type().id() != LogicalTypeId::VARCHAR) {
        return false;
      }
      out.push_back({
        .kind = RawPredicateKind::COMPARE,
        .compare = type,
        .values = {StringValue::Get(value)},
      });
      return true;
    }
    default:
      return false;
  }
}

bool RawPasses(const std::vector<RawPredicate>& predicates, const char* value,
               idx_t size, bool null) {
  for (auto& predicate : predicates) {
    if (predicate.kind == RawPredicateKind::IS_NULL) {
      if (!null) {
        return false;
      }
      continue;
    }
    if (null) {
      return false;
    }
    const std::string_view field(value, size);
    switch (predicate.kind) {
      case RawPredicateKind::IS_NOT_NULL:
        break;
      case RawPredicateKind::LIKE:
      case RawPredicateKind::NOT_LIKE:
        if (predicate.like->Match(const_data_ptr_cast(value), size) !=
            (predicate.kind == RawPredicateKind::LIKE)) {
          return false;
        }
        break;
      default:
        if (!RawCompare(predicate.compare, field, predicate.values[0])) {
          return false;
        }
        break;
    }
  }
  return true;
}

RawContains::RawContains(std::shared_ptr<const LikeMatcher> like_p)
  : like(std::move(like_p)) {}

RawContains::~RawContains() = default;

std::shared_ptr<RawContains> RawContains::TryCreate(
  const std::vector<RawPredicate>& predicates) {
  if (predicates.size() != 1) {
    return nullptr;
  }
  auto& predicate = predicates[0];
  if (predicate.kind != RawPredicateKind::LIKE || predicate.anchored_start ||
      predicate.anchored_end || !predicate.like ||
      predicate.like->Segments().size() != 1) {
    return nullptr;
  }
  return std::make_shared<RawContains>(predicate.like);
}

idx_t RawContains::Find(const char* base, const uint32_t* starts,
                        const uint32_t* ends, idx_t count,
                        uint32_t* matches) const {
  idx_t matched = 0;
  if (count == 0) {
    return matched;
  }
  const auto& segment = like->Segments()[0];
  const auto& needle = segment.pattern;
  const char* const end = base + ends[count - 1];
  idx_t value = 0;
  const char* position = base + starts[0];
  while (const char* hit = segment.finder.Find(needle, position, end)) {
    const auto offset = UnsafeNumericCast<uint32_t>(hit - base);
    while (ends[value] <= offset) {
      value++;
    }
    if (offset >= starts[value] && offset + needle.size() <= ends[value]) {
      matches[matched++] = UnsafeNumericCast<uint32_t>(value);
    } else if (offset < starts[value]) {
      position = base + starts[value];
      continue;
    }
    if (++value == count) {
      break;
    }
    position = base + starts[value];
  }
  return matched;
}

}  // namespace duckdb
