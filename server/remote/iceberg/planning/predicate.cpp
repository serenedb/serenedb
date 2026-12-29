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

#include "server/remote/iceberg/planning/predicate.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <bit>

#include "iresearch/types/statistics/geometry.hpp"
#include "iresearch/types/variant/iterator.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/scalar/tablefilter/filters.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/conjunction.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/operator.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/filter/expression_filter.hpp"
#include "server/planner/operator/visitor.hpp"
#include "server/remote/iceberg/expression/hash.hpp"
#include "server/remote/iceberg/expression/value.hpp"

namespace duckdb {
namespace {

struct BoundExpressionReplacer : public LogicalOperatorVisitor {
 public:
  BoundExpressionReplacer(const Value& val) : val(val) {}

 public:
  std::unique_ptr<Expression> VisitReplace(
    BoundReferenceExpression& expr,
    std::unique_ptr<Expression>* expr_ptr) override {
    if (expr.Index() != 0) {
      return nullptr;
    }
    auto& return_type = expr.GetReturnType();
    return std::make_unique<BoundConstantExpression>(
      val.DefaultCastAs(return_type, true));
  }

 public:
  const Value& val;
};

}  // namespace

static bool NaNMayMatch(const Value& constant, ExpressionType comparison_type,
                        const IcebergPredicateStats& stats) {
  auto type_id = constant.type().id();
  if ((stats.has_nan && !*stats.has_nan) ||
      (type_id != LogicalTypeId::FLOAT && type_id != LogicalTypeId::DOUBLE)) {
    return false;
  }
  switch (comparison_type) {
    case ExpressionType::COMPARE_GREATERTHAN:
    case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
      return true;
    case ExpressionType::COMPARE_EQUAL:
      return IcebergValue::IsNaN(constant);
    default:
      return false;
  }
}

template<typename TRANSFORM>
static bool MatchBoundsConstantTemplated(const Value& constant,
                                         ExpressionType comparison_type,
                                         const IcebergPredicateStats& stats,
                                         const IcebergTransform& transform) {
  const bool has_not_null = stats.has_not_null && !stats.BoundsAreNull();
  if (constant.IsNull()) {
    switch (comparison_type) {
      case ExpressionType::COMPARE_DISTINCT_FROM:
        return has_not_null;
      case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
        return stats.has_null;
      default:
        return false;
    }
  }

  auto constant_value = TRANSFORM::ApplyTransform(constant, transform);
  if (constant_value.IsNull()) {
    //! Comparison with NULL is never true here
    return false;
  }

  if (!has_not_null) {
    return comparison_type == ExpressionType::COMPARE_DISTINCT_FROM;
  }

  if (!stats.upper_bound || !stats.lower_bound) {
    // we do not have upper or lower bounds, assume the file matches.
    return true;
  }

  if (NaNMayMatch(constant_value, comparison_type, stats)) {
    // bounds exclude NaN, but the file may hold NaN rows that match the
    // comparison.
    return true;
  }

  switch (comparison_type) {
    case ExpressionType::COMPARE_EQUAL:
      return TRANSFORM::CompareEqual(constant_value, stats);
    case ExpressionType::COMPARE_GREATERTHAN:
      return TRANSFORM::CompareGreaterThan(constant_value, stats);
    case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
      return TRANSFORM::CompareGreaterThanOrEqual(constant_value, stats);
    case ExpressionType::COMPARE_LESSTHAN:
      return TRANSFORM::CompareLessThan(constant_value, stats);
    case ExpressionType::COMPARE_LESSTHANOREQUALTO:
      return TRANSFORM::CompareLessThanOrEqual(constant_value, stats);
    default:
      //! Conservative approach: we don't know, so we just say it's not filtered
      //! out
      return true;
  }
}

static bool MatchBoundsConstant(const Value& constant,
                                ExpressionType comparison_type,
                                const IcebergPredicateStats& stats,
                                const IcebergTransform& transform) {
  switch (transform.Type()) {
    case IcebergTransformType::IDENTITY:
      return MatchBoundsConstantTemplated<IdentityTransform>(
        constant, comparison_type, stats, transform);
    case IcebergTransformType::BUCKET:
      return MatchBoundsConstantTemplated<BucketTransform>(
        constant, comparison_type, stats, transform);
    case IcebergTransformType::TRUNCATE:
      return MatchBoundsConstantTemplated<TruncateTransform>(
        constant, comparison_type, stats, transform);
    case IcebergTransformType::YEAR:
      return MatchBoundsConstantTemplated<YearTransform>(
        constant, comparison_type, stats, transform);
    case IcebergTransformType::MONTH:
      return MatchBoundsConstantTemplated<MonthTransform>(
        constant, comparison_type, stats, transform);
    case IcebergTransformType::DAY:
      return MatchBoundsConstantTemplated<DayTransform>(
        constant, comparison_type, stats, transform);
    case IcebergTransformType::HOUR:
      return MatchBoundsConstantTemplated<HourTransform>(
        constant, comparison_type, stats, transform);
    case IcebergTransformType::VOID:
      return true;
    default:
      throw InvalidConfigurationException("Transform '%s' not implemented",
                                          transform.RawType());
  }
}

static bool MatchBoundsIsNullFilter(const IcebergPredicateStats& stats) {
  return stats.has_null == true;
}

static bool MatchBoundsIsNotNullFilter(const IcebergPredicateStats& stats) {
  return stats.has_not_null == true;
}

static bool HasSameTypeRank(const Value& key, const Value& other) {
  const auto& a = StringValue::Get(key);
  const auto& b = StringValue::Get(other);
  return !a.empty() && !b.empty() && a[0] == b[0];
}

static bool TryEvaluateVariantScalarBound(ClientContext& context,
                                          const Expression& expr,
                                          Value& result) {
  auto& comparator = downCast<BoundFunctionExpression>(expr);
  D_ASSERT(comparator.Function().GetName() == "variant_comparator");
  D_ASSERT(comparator.GetChildren().size() == 1);

  Value bound;
  if (!ExpressionExecutor::TryEvaluateFoldable(
        context, *comparator.GetChildren()[0], bound) ||
      bound.IsNull()) {
    return false;
  }
  D_ASSERT(bound.type().id() == LogicalTypeId::VARIANT);
  Vector bound_vector(bound, count_t(1));
  VariantIterator iterator(bound_vector);
  switch (iterator.Root(0).GetTypeId()) {
    case VariantLogicalType::VARIANT_NULL:
    case VariantLogicalType::OBJECT:
    case VariantLogicalType::ARRAY:
      // Missing fields and reconstructed containers are not scalar bounds.
      return false;
    default:
      return ExpressionExecutor::TryEvaluateFoldable(context, expr, result);
  }
}

bool MatchVariantBounds(ClientContext& context, ExpressionType comparison_type,
                        const Expression& left, const Expression& right,
                        const IcebergPredicateStats& stats,
                        const IcebergTransform& transform) {
  if (comparison_type == ExpressionType::COMPARE_GREATERTHAN ||
      comparison_type == ExpressionType::COMPARE_GREATERTHANOREQUALTO) {
    return true;
  }
  if (!stats.lower_bound || !stats.upper_bound) {
    return true;
  }
  BoundExpressionReplacer lower_replacer(*stats.lower_bound);
  BoundExpressionReplacer upper_replacer(*stats.upper_bound);
  auto lower_copy = left.Copy();
  auto upper_copy = left.Copy();
  lower_replacer.VisitExpression(&lower_copy);
  upper_replacer.VisitExpression(&upper_copy);

  Value right_constant;
  if (!ExpressionExecutor::TryEvaluateFoldable(context, right,
                                               right_constant) ||
      right_constant.IsNull()) {
    return true;
  }

  Value transformed_lower_bound;
  Value transformed_upper_bound;
  if (!TryEvaluateVariantScalarBound(context, *lower_copy,
                                     transformed_lower_bound)) {
    return true;
  }
  if (!TryEvaluateVariantScalarBound(context, *upper_copy,
                                     transformed_upper_bound)) {
    return true;
  }
  if (!HasSameTypeRank(transformed_lower_bound, right_constant) ||
      !HasSameTypeRank(transformed_upper_bound, right_constant)) {
    return true;
  }
  IcebergPredicateStats transformed_stats(stats);
  transformed_stats.lower_bound = transformed_lower_bound;
  transformed_stats.upper_bound = transformed_upper_bound;

  return MatchBoundsConstant(right_constant, comparison_type, transformed_stats,
                             transform);
}

static bool IsDirectReference(const Expression& expr) {
  switch (expr.GetExpressionClass()) {
    case ExpressionClass::BOUND_REF:
    case ExpressionClass::BOUND_COLUMN_REF:
      return true;
    default: {
      return false;
    }
  }
}

static bool IsVariantExtract(const Expression& expr) {
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
    return false;
  }
  auto& variant_extract = downCast<BoundFunctionExpression>(expr);
  if (variant_extract.Function().GetName() != "variant_extract") {
    return false;
  }
  if (variant_extract.GetChildren().empty()) {
    return false;
  }
  return true;
}

static bool IsVariantReference(const Expression& expr) {
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
    return false;
  }
  auto& variant_comparator_func = downCast<BoundFunctionExpression>(expr);
  if (variant_comparator_func.Function().GetName() != "variant_comparator") {
    return false;
  }
  if (variant_comparator_func.GetChildren().size() != 1) {
    return false;
  }

  std::reference_wrapper<const Expression> current_expr(
    *variant_comparator_func.GetChildren()[0]);
  while (IsVariantExtract(current_expr)) {
    auto& func = downCast<BoundFunctionExpression>(current_expr.get());
    current_expr = *func.GetChildren()[0];
  }
  return IsDirectReference(current_expr);
}

static bool MatchBoundsExpression(ClientContext& context,
                                  const std::unique_ptr<Expression>& expr_p,
                                  const IcebergPredicateStats& stats,
                                  const IcebergTransform& transform) {
  auto& expr = *expr_p;
  if (BoundComparisonExpression::IsComparison(expr)) {
    auto& compare_expr = downCast<BoundFunctionExpression>(expr);
    auto comparison_type = compare_expr.GetExpressionType();
    auto& left = BoundComparisonExpression::Left(compare_expr);
    auto& right = BoundComparisonExpression::Right(compare_expr);
    const bool right_is_const =
      right.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT;
    const bool left_is_const =
      left.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT;

    const bool left_is_ref = IsDirectReference(left);
    const bool right_is_ref = IsDirectReference(right);

    const bool is_identity = transform.Type() == IcebergTransformType::IDENTITY;

    if (right_is_const && left_is_const) {
      return true;
    } else if (right_is_const) {
      if (left_is_ref) {
        return MatchBoundsConstant(
          downCast<BoundConstantExpression>(right).GetValue(), comparison_type,
          stats, transform);
      } else if (is_identity && IsVariantReference(left)) {
        return MatchVariantBounds(context, comparison_type, left, right, stats,
                                  transform);
      }
    } else if (left_is_const) {
      if (right_is_ref) {
        return MatchBoundsConstant(
          downCast<BoundConstantExpression>(left).GetValue(),
          FlipComparisonExpression(comparison_type), stats, transform);
      } else if (is_identity && IsVariantReference(right)) {
        return MatchVariantBounds(context,
                                  FlipComparisonExpression(comparison_type),
                                  right, left, stats, transform);
      }
    }
    return true;
  }

  switch (expr.GetExpressionClass()) {
    case ExpressionClass::BOUND_CONJUNCTION: {
      const auto& children =
        downCast<BoundConjunctionExpression>(expr).GetChildren();
      const auto matches = [&](const std::unique_ptr<Expression>& child) {
        return MatchBoundsExpression(context, child, stats, transform);
      };
      return expr.GetExpressionType() == ExpressionType::CONJUNCTION_AND
               ? absl::c_all_of(children, matches)
               : absl::c_any_of(children, matches);
    }
    case ExpressionClass::BOUND_OPERATOR: {
      auto& bound_operator_expr = downCast<BoundOperatorExpression>(expr);
      switch (expr.GetExpressionType()) {
        case ExpressionType::OPERATOR_IS_NULL:
        case ExpressionType::OPERATOR_IS_NOT_NULL: {
          //! Expressions can be arbitrarily complex, and we currently only
          //! support IS NULL/IS NOT NULL checks against the column itself, i.e.
          //! where the expression is a BOUND_OPERATOR with type
          //! OPERATOR_IS_NULL/_IS_NOT_NULL with a single child expression of
          //! type BOUND_REF.
          //!
          //! See duckdb/duckdb-iceberg#464
          if (bound_operator_expr.GetChildren().size() != 1 ||
              !IsDirectReference(*bound_operator_expr.GetChildren()[0])) {
            //! We can't evaluate expressions that aren't direct column
            //! references
            return true;
          }
          if (expr.GetExpressionType() == ExpressionType::OPERATOR_IS_NULL) {
            return MatchBoundsIsNullFilter(stats);
          }
          D_ASSERT(expr.GetExpressionType() ==
                   ExpressionType::OPERATOR_IS_NOT_NULL);
          return MatchBoundsIsNotNullFilter(stats);
        }
        case ExpressionType::COMPARE_IN: {
          if (bound_operator_expr.GetChildren().empty() ||
              !IsDirectReference(*bound_operator_expr.GetChildren()[0])) {
            return true;
          }
          for (idx_t i = 1; i < bound_operator_expr.GetChildren().size(); i++) {
            if (bound_operator_expr.GetChildren()[i]->GetExpressionClass() !=
                ExpressionClass::BOUND_CONSTANT) {
              return true;
            }
            auto& value = downCast<BoundConstantExpression>(
                            *bound_operator_expr.GetChildren()[i])
                            .GetValue();
            if (MatchBoundsConstant(value, ExpressionType::COMPARE_EQUAL, stats,
                                    transform)) {
              return true;
            }
          }
          return false;
        }
        default:
          return true;
      }
    }
    case ExpressionClass::BOUND_FUNCTION: {
      if (stats.geometry_stats) {
        auto result = ExpressionFilter::CheckExpressionStatistics(
          expr, *stats.geometry_stats);
        return result != FilterPropagateResult::FILTER_ALWAYS_FALSE;
      }

      auto& func = downCast<BoundFunctionExpression>(expr);
      if (func.Function().GetName() == OptionalFilterScalarFun::NAME &&
          func.BindInfo()) {
        auto& data = downCast<OptionalFilterFunctionData>(*func.BindInfo());
        if (data.child_filter_expr) {
          return MatchBoundsExpression(context, data.child_filter_expr, stats,
                                       transform);
        }
        //! child filter wasn't populated (yet?) for some reason, just be
        //! conservative
        return true;
      }
      if (func.Function().GetName() ==
            SelectivityOptionalFilterScalarFun::NAME &&
          func.BindInfo()) {
        auto& data =
          downCast<SelectivityOptionalFilterFunctionData>(*func.BindInfo());
        if (data.child_filter_expr) {
          return MatchBoundsExpression(context, data.child_filter_expr, stats,
                                       transform);
        }
        //! child filter wasn't populated (yet?) for some reason, just be
        //! conservative
        return true;
      }
      return true;
    }
    default:
      //! Conservative approach: we don't know what this is, just say it doesn't
      //! filter anything
      return true;
  }
}

template<typename T>
static void IncludeWrappedPartition(int32_t width, int64_t first_key,
                                    int64_t last_key, int64_t& lower,
                                    int64_t& upper) {
  constexpr T kMinimum = NumericLimits<T>::Minimum();
  const auto wrapped = IcebergHash::TruncateInteger(width, kMinimum);
  if (wrapped < first_key || wrapped > last_key) {
    return;
  }
  lower = std::min<int64_t>(lower, kMinimum);
  if (first_key == last_key) {
    upper = kMinimum - (kMinimum % width) - 1;
  }
}

static IcebergPredicateStats TruncatedSourceBounds(
  const IcebergPredicateStats& stats, int32_t width) {
  const auto first_key = stats.lower_bound->GetValue<int64_t>();
  const auto last_key = stats.upper_bound->GetValue<int64_t>();
  auto result = stats;
  if (width > (1 << 30) && first_key <= NumericLimits<int32_t>::Maximum() &&
      last_key >= NumericLimits<int32_t>::Minimum()) {
    result.lower_bound.reset();
    result.upper_bound.reset();
    return result;
  }
  const bool is_bigint =
    stats.lower_bound->type().id() == LogicalTypeId::BIGINT ||
    stats.upper_bound->type().id() == LogicalTypeId::BIGINT;
  const auto maximum = is_bigint ? NumericLimits<int64_t>::Maximum()
                                 : NumericLimits<int32_t>::Maximum();
  auto lower = first_key;
  auto upper = std::min<int64_t>(last_key, maximum - (width - 1)) + width - 1;
  IncludeWrappedPartition<int32_t>(width, first_key, last_key, lower, upper);
  if (is_bigint) {
    IncludeWrappedPartition<int64_t>(width, first_key, last_key, lower, upper);
  }
  const auto type = is_bigint ? LogicalType::BIGINT : LogicalType::INTEGER;
  result.SetLowerBound(Value::Numeric(type, lower));
  result.SetUpperBound(Value::Numeric(type, upper));
  return result;
}

bool IcebergPredicate::MatchBounds(ClientContext& context,
                                   const ExpressionFilter& filter,
                                   const IcebergPredicateStats& stats,
                                   const IcebergTransform& transform) {
  if (transform.Type() == IcebergTransformType::TRUNCATE &&
      !std::has_single_bit(transform.GetTruncateWidth()) && stats.lower_bound &&
      stats.upper_bound && !stats.lower_bound->IsNull() &&
      !stats.upper_bound->IsNull()) {
    const auto type = stats.lower_bound->type().id();
    if (type == LogicalTypeId::INTEGER || type == LogicalTypeId::BIGINT) {
      return MatchBoundsExpression(
        context, filter.expr,
        TruncatedSourceBounds(
          stats, NumericCast<int32_t>(transform.GetTruncateWidth())),
        IcebergTransform::Identity());
    }
  }
  return MatchBoundsExpression(context, filter.expr, stats, transform);
}

}  // namespace duckdb
