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

#include "server/formats/raw_predicates.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>

#include "iresearch/types/comparison_axis.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "re2/literal_finder.h"
#include "server/function/scalar/string/like_matcher.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/conjunction.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/operator.hpp"
#include "server/planner/filter/expression_filter.hpp"

namespace duckdb {
namespace {

bool IsStringColumnRef(const Expression& expr) {
  return ExpressionFilter::IsSimpleFilterColumnRef(expr) &&
         expr.GetReturnType().id() == LogicalTypeId::VARCHAR &&
         !expr.GetReturnType().IsNamed();
}

bool RawCompare(ExpressionType type, std::string_view field,
                const std::string& constant) {
  const string_t left(field.data(), UnsafeNumericCast<uint32_t>(field.size()));
  const string_t right(constant.data(),
                       UnsafeNumericCast<uint32_t>(constant.size()));
  return irs::Resolve<ValueComparisons>(
    type,
    [&]<typename OP> IRS_FORCE_INLINE { return OP::Operation(left, right); });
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
  auto pattern = BoundConstantExpression::TryGetText(*children[1]);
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
          ComparisonAcceptsNulls(type)) {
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

namespace {

void ImproveNeedle(const Expression& expr, bool alone, PatternNeedle& best) {
  if (expr.GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
    for (auto& child :
         downCast<BoundConjunctionExpression>(expr).GetChildren()) {
      ImproveNeedle(*child, false, best);
    }
    return;
  }
  const bool inverted =
    expr.GetExpressionType() == ExpressionType::OPERATOR_NOT;
  auto& pattern =
    inverted ? *downCast<BoundOperatorExpression>(expr).GetChildren()[0] : expr;
  std::vector<RawPredicate> predicates;
  if (!CollectRawPattern(pattern, inverted, predicates)) {
    return;
  }
  auto& predicate = predicates.front();
  const bool negated = predicate.kind == RawPredicateKind::NOT_LIKE;
  if (negated && !alone) {
    return;
  }
  const auto& segments = predicate.like->Segments();
  const auto longest = absl::c_max_element(
    segments, [](const LikeSegment& a, const LikeSegment& b) {
      return a.pattern.size() < b.pattern.size();
    });
  if (longest == segments.end() ||
      longest->pattern.size() <=
        (best.segment ? best.segment->pattern.size() : 0)) {
    return;
  }
  const bool one = alone && segments.size() == 1 && !predicate.anchored_end;
  best = {.like = predicate.like,
          .segment = &*longest,
          .negated = negated,
          .whole = one && !predicate.anchored_start,
          .prefix = one && predicate.anchored_start};
}

}  // namespace

PatternNeedle FindNeedle(const Expression& expr) {
  PatternNeedle best;
  ImproveNeedle(expr, true, best);
  return best;
}

bool RawPasses(std::span<const RawPredicate> predicates, const char* value,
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

std::shared_ptr<RawContains> RawContains::TryCreate(
  std::span<const RawPredicate> predicates) {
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

const LikeSegment& RawContains::Needle() const { return like->Segments()[0]; }

idx_t RawContains::Find(const char* base, const uint32_t* starts,
                        const uint32_t* ends, idx_t count,
                        uint32_t* matches) const {
  idx_t matched = 0;
  if (count == 0) {
    return matched;
  }
  const auto& segment = Needle();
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
