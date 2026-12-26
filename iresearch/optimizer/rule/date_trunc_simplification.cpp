////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/optimizer/rule/date_trunc_simplification.hpp"

#include "iresearch/common/enums/date_part_specifier.hpp"
#include "iresearch/common/enums/expression_type.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/function/builtin_function_lookup.hpp"
#include "iresearch/function/function.hpp"
#include "iresearch/optimizer/expression_rewriter.hpp"
#include "iresearch/optimizer/matcher/expression_matcher.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_comparison_expression.hpp"
#include "iresearch/planner/expression/bound_conjunction_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression/bound_operator_expression.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {
namespace {

bool IsFinerThanDay(DatePartSpecifier part) {
  switch (part) {
    case DatePartSpecifier::MICROSECONDS:
    case DatePartSpecifier::MILLISECONDS:
    case DatePartSpecifier::SECOND:
    case DatePartSpecifier::EPOCH:
    case DatePartSpecifier::MINUTE:
    case DatePartSpecifier::HOUR:
      return true;
    default:
      return false;
  }
}

bool TruncatesYearsTowardsZero(DatePartSpecifier part) {
  return part == DatePartSpecifier::DECADE ||
         part == DatePartSpecifier::CENTURY ||
         part == DatePartSpecifier::MILLENNIUM;
}

bool IsInFirstYearOrBefore(const Value& value) {
  if (value.IsNull()) {
    return false;
  }
  const auto date = value.DefaultTryCastAs(LogicalType::DATE);
  return !date || date->IsNull() ||
         Date::ExtractYear(date->GetValue<date_t>()) <= 1;
}

}  // namespace

DateTruncSimplificationRule::DateTruncSimplificationRule(
  ExpressionRewriter& rewriter)
  : Rule(rewriter) {
  auto op = std::make_unique<ComparisonExpressionMatcher>();

  auto lhs = std::make_unique<FunctionExpressionMatcher>();
  static constexpr std::string_view kDateTruncFunctions[]{"date_trunc",
                                                          "datetrunc"};
  lhs->function = std::make_unique<ManyFunctionMatcher>(kDateTruncFunctions);
  lhs->matchers.push_back(std::make_unique<ConstantExpressionMatcher>());
  lhs->matchers.push_back(std::make_unique<ExpressionMatcher>());
  lhs->policy = SetMatcher::Policy::ORDERED;

  auto rhs = std::make_unique<ConstantExpressionMatcher>();

  op->matchers.push_back(std::move(lhs));
  op->matchers.push_back(std::move(rhs));
  op->policy = SetMatcher::Policy::UNORDERED;

  root = std::move(op);
}

std::unique_ptr<Expression> DateTruncSimplificationRule::Apply(
  LogicalOperator& op,
  std::vector<std::reference_wrapper<Expression>>& bindings, bool& changes_made,
  bool is_root) {
  auto& expr = downCast<BoundFunctionExpression>(bindings[0].get());
  auto comparison_type = expr.GetExpressionType();
  auto& left = BoundComparisonExpression::LeftMutable(expr);
  auto& right = BoundComparisonExpression::RightMutable(expr);

  auto& date_part = downCast<BoundConstantExpression>(bindings[2].get());
  // We must have only a column on the LHS.
  if (bindings[3].get().GetExpressionType() !=
      ExpressionType::BOUND_COLUMN_REF) {
    return nullptr;
  }

  auto& column_part = downCast<BoundColumnRefExpression>(bindings[3].get());
  if (column_part.GetReturnType().id() == LogicalTypeId::TIMESTAMP_TZ) {
    return nullptr;
  }
  auto& rhs = downCast<BoundConstantExpression>(bindings[4].get());
  DatePartSpecifier part;
  if (date_part.GetValue().IsNull() ||
      !TryGetDatePartSpecifier(StringValue::Get(date_part.GetValue()), part)) {
    return nullptr;
  }
  const bool compares_time =
    column_part.GetReturnType().id() == LogicalTypeId::DATE &&
    IsFinerThanDay(part);
  const auto return_type = compares_time ? LogicalType(LogicalType::TIMESTAMP)
                                         : column_part.GetReturnType();

  // Determine whether or not the column name is on the lhs or rhs.
  const bool col_is_lhs =
    (left->GetExpressionClass() == ExpressionClass::BOUND_FUNCTION);

  // We want to treat rhs >= col equivalently to col <= rhs.
  // So, get the expression type if it was ordered such that the constant was
  // actually on the right hand side.
  ExpressionType rhs_comparison_type = comparison_type;
  if (!col_is_lhs) {
    rhs_comparison_type = FlipComparisonExpression(comparison_type);
  }

  auto& column_side = col_is_lhs ? left : right;
  auto& constant_side = col_is_lhs ? right : left;

  // date_trunc preserves temporal infinities, so only remove the function call.
  if (IsInfinity(rhs.GetValue())) {
    ReplaceDateTruncWithColumn(column_side, constant_side, column_part,
                               return_type);
    changes_made = true;
    return nullptr;
  }

  if (TruncatesYearsTowardsZero(part) &&
      IsInFirstYearOrBefore(rhs.GetValue())) {
    return nullptr;
  }

  // Check whether trunc(date_part, constant_rhs) = constant_rhs.
  const bool is_truncated = DateIsTruncated(date_part, rhs);

  switch (rhs_comparison_type) {
    case ExpressionType::COMPARE_EQUAL:
    case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
      // We handle two very similar optimizations here:
      //
      // date_trunc(part, column) = constant_rhs  -->  column >=
      // date_trunc(part, constant_rhs) AND
      //                                               column < date_trunc(part,
      //                                               date_add(constant_rhs,
      //                                                                                  INTERVAL 1 part))
      //    or, if date_trunc(part, constant_rhs) <> constant_rhs, this is
      //    unsatisfiable
      //
      // ----
      //
      // date_trunc(part, column) IS NOT DISTINCT FROM constant_rhs
      //
      //   Here we have two cases: when constant_rhs is NULL, this simplifies
      //   to:
      //
      // column IS NULL
      //
      //   Otherwise, the expression becomes:
      //
      // (column >= date_trunc(part, constant_rhs) AND
      //  column < date_trunc(part, date_add(constant_rhs, INTERVAL 1 part)) AND
      //  column IS NOT NULL)
      //
      {
        // First check if we can just return `column IS NULL`.
        if (rhs_comparison_type == ExpressionType::COMPARE_NOT_DISTINCT_FROM &&
            rhs.GetValue().IsNull()) {
          auto op = std::make_unique<BoundOperatorExpression>(
            ExpressionType::OPERATOR_IS_NULL, LogicalType::BOOLEAN);
          op->GetChildrenMutable().push_back(column_part.Copy());
          return std::move(op);
        } else {
          if (!is_truncated) {
            // unsatisfiable - but only IS NOT DISTINCT FROM may fold a NULL
            // input to FALSE; plain = must still propagate NULL
            if (rhs_comparison_type ==
                ExpressionType::COMPARE_NOT_DISTINCT_FROM) {
              return std::make_unique<BoundConstantExpression>(
                Value::BOOLEAN(false));
            }
            return ExpressionRewriter::ConstantOrNull(
              GetContext(), column_part.Copy(), Value::BOOLEAN(false));
          }

          auto trunc = CreateTrunc(date_part, rhs, return_type);
          if (!trunc) {
            return nullptr;
          }

          auto trunc_add = CreateTruncAdd(date_part, rhs, return_type);
          if (!trunc_add) {
            return nullptr;
          }

          auto gteq = BoundComparisonExpression::Create(
            ExpressionType::COMPARE_GREATERTHANOREQUALTO,
            CopyColumn(column_part, return_type), std::move(trunc));
          auto lt = BoundComparisonExpression::Create(
            ExpressionType::COMPARE_LESSTHAN,
            CopyColumn(column_part, return_type), std::move(trunc_add));

          // For IS NOT DISTINCT FROM, we also have to add the extra NULL term.
          if (rhs_comparison_type ==
              ExpressionType::COMPARE_NOT_DISTINCT_FROM) {
            auto comp = std::make_unique<BoundConjunctionExpression>(
              ExpressionType::CONJUNCTION_AND, std::move(gteq), std::move(lt));

            auto isnotnull = std::make_unique<BoundOperatorExpression>(
              ExpressionType::OPERATOR_IS_NOT_NULL, LogicalType::BOOLEAN);
            isnotnull->GetChildrenMutable().push_back(column_part.Copy());

            return std::make_unique<BoundConjunctionExpression>(
              ExpressionType::CONJUNCTION_AND, std::move(comp),
              std::move(isnotnull));
          } else {
            return std::make_unique<BoundConjunctionExpression>(
              ExpressionType::CONJUNCTION_AND, std::move(gteq), std::move(lt));
          }
        }
      }

    case ExpressionType::COMPARE_NOTEQUAL:
    case ExpressionType::COMPARE_DISTINCT_FROM:
      // We handle two very similar optimizations here:
      //
      // date_trunc(part, column) <> constant_rhs  -->  column <
      // date_trunc(part, constant_rhs) OR
      //                                                column >=
      //                                                date_trunc(part,
      //                                                date_add(constant_rhs,
      //                                                                                    INTERVAL 1 part))
      //   or, if date_trunc(part, constant_rhs) <> constant_rhs, this is always
      //   true
      //
      // ----
      //
      // date_trunc(part, column) IS DISTINCT FROM constant_rhs
      //
      //   Here we have two cases: when constant_rhs is NULL, this simplifies
      //   to:
      //
      // column IS NOT NULL
      //
      //   Otherwise, the expression becomes:
      //
      // (column < date_trunc(part, constant_rhs) OR
      //  column >= date_trunc(part, date_add(constant_rhs, INTERVAL 1 part)) OR
      //  column IS NULL)
      //
      {
        if (rhs_comparison_type == ExpressionType::COMPARE_DISTINCT_FROM &&
            rhs.GetValue().IsNull()) {
          // Return 'column IS NOT NULL'.
          auto op = std::make_unique<BoundOperatorExpression>(
            ExpressionType::OPERATOR_IS_NOT_NULL, LogicalType::BOOLEAN);
          op->GetChildrenMutable().push_back(column_part.Copy());
          return std::move(op);
        } else {
          if (!is_truncated) {
            // always true - but only IS DISTINCT FROM may fold a NULL input to
            // TRUE; plain <> must still propagate NULL
            if (rhs_comparison_type == ExpressionType::COMPARE_DISTINCT_FROM) {
              return std::make_unique<BoundConstantExpression>(
                Value::BOOLEAN(true));
            }
            return ExpressionRewriter::ConstantOrNull(
              GetContext(), column_part.Copy(), Value::BOOLEAN(true));
          }

          auto trunc = CreateTrunc(date_part, rhs, return_type);
          if (!trunc) {
            return nullptr;
          }

          auto trunc_add = CreateTruncAdd(date_part, rhs, return_type);
          if (!trunc_add) {
            return nullptr;
          }

          auto lt = BoundComparisonExpression::Create(
            ExpressionType::COMPARE_LESSTHAN,
            CopyColumn(column_part, return_type), std::move(trunc));
          auto gteq = BoundComparisonExpression::Create(
            ExpressionType::COMPARE_GREATERTHANOREQUALTO,
            CopyColumn(column_part, return_type), std::move(trunc_add));

          // If this is a DISTINCT FROM, we need to add the 'column IS NULL'
          // term.
          if (rhs_comparison_type == ExpressionType::COMPARE_DISTINCT_FROM) {
            auto comp = std::make_unique<BoundConjunctionExpression>(
              ExpressionType::CONJUNCTION_OR, std::move(gteq), std::move(lt));

            auto isnull = std::make_unique<BoundOperatorExpression>(
              ExpressionType::OPERATOR_IS_NULL, LogicalType::BOOLEAN);
            isnull->GetChildrenMutable().push_back(column_part.Copy());

            return std::make_unique<BoundConjunctionExpression>(
              ExpressionType::CONJUNCTION_OR, std::move(comp),
              std::move(isnull));
          } else {
            return std::make_unique<BoundConjunctionExpression>(
              ExpressionType::CONJUNCTION_OR, std::move(gteq), std::move(lt));
          }
        }
      }
      return nullptr;

    case ExpressionType::COMPARE_LESSTHAN:
    case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
      // date_trunc(part, column) <  constant_rhs  -->  column <
      // date_trunc(part, date_add(constant_rhs,
      //                                                                                    INTERVAL 1 part))
      // date_trunc(part, column) >= constant_rhs  -->  column >=
      // date_trunc(part, date_add(constant_rhs,
      //                                                                                    INTERVAL 1 part))
      {
        // The optimization for < and >= is a little tricky: if trunc(rhs) =
        // rhs, then we need to just use the rhs as-is, instead of using
        // trunc(rhs + 1 date_part).
        if (!is_truncated) {
          // Create date_trunc(part, date_add(rhs, INTERVAL 1 part)) and fold
          // the constant.
          auto trunc = CreateTruncAdd(date_part, rhs, return_type);
          if (!trunc) {
            return nullptr;  // Something went wrong---don't do the
                             // optimization.
          }

          column_side = CopyColumn(column_part, return_type);
          constant_side = std::move(trunc);
        } else {
          // If the RHS is already truncated (i.e.  date_trunc(part, rhs) =
          // rhs), then we can use it as-is.
          ReplaceDateTruncWithColumn(column_side, constant_side, column_part,
                                     return_type);
        }

        changes_made = true;
        return nullptr;
      }

    case ExpressionType::COMPARE_LESSTHANOREQUALTO:
    case ExpressionType::COMPARE_GREATERTHAN:
      // date_trunc(part, column) <= constant_rhs  -->  column <
      // date_trunc(part, date_add(constant_rhs,
      //                                                                                    INTERVAL 1 part))
      // date_trunc(part, column) >  constant_rhs  -->  column >=
      // date_trunc(part, date_add(constant_rhs,
      //                                                                                    INTERVAL 1 part))
      {
        // Create date_trunc(part, date_add(rhs, INTERVAL 1 part)) and fold the
        // constant.
        auto trunc = CreateTruncAdd(date_part, rhs, return_type);
        if (!trunc) {
          return nullptr;  // Something went wrong---don't do the optimization.
        }

        column_side = CopyColumn(column_part, return_type);
        constant_side = std::move(trunc);

        // > needs to become >=, and <= needs to become <.
        if (rhs_comparison_type == ExpressionType::COMPARE_GREATERTHAN) {
          if (col_is_lhs) {
            BoundComparisonExpression::SetType(
              expr, ExpressionType::COMPARE_GREATERTHANOREQUALTO);
          } else {
            BoundComparisonExpression::SetType(
              expr, ExpressionType::COMPARE_LESSTHANOREQUALTO);
          }
        } else {
          if (col_is_lhs) {
            BoundComparisonExpression::SetType(
              expr, ExpressionType::COMPARE_LESSTHAN);
          } else {
            BoundComparisonExpression::SetType(
              expr, ExpressionType::COMPARE_GREATERTHAN);
          }
        }

        changes_made = true;
        return nullptr;
      }

    default:
      return nullptr;
  }
}

std::string DateTruncSimplificationRule::DatePartToFunc(
  const DatePartSpecifier& date_part) {
  switch (date_part) {
    // These specifiers can be used as intervals.
    case DatePartSpecifier::YEAR:
      return "to_years";
    case DatePartSpecifier::MONTH:
      return "to_months";
    case DatePartSpecifier::DAY:
      return "to_days";
    case DatePartSpecifier::DECADE:
      return "to_decades";
    case DatePartSpecifier::CENTURY:
      return "to_centuries";
    case DatePartSpecifier::MILLENNIUM:
      return "to_millennia";
    case DatePartSpecifier::MICROSECONDS:
      return "to_microseconds";
    case DatePartSpecifier::MILLISECONDS:
      return "to_milliseconds";
    case DatePartSpecifier::SECOND:
      return "to_seconds";
    case DatePartSpecifier::MINUTE:
      return "to_minutes";
    case DatePartSpecifier::HOUR:
      return "to_hours";
    case DatePartSpecifier::WEEK:
      return "to_weeks";
    case DatePartSpecifier::QUARTER:
      return "to_quarters";

    // These specifiers cannot be used as intervals and can only be used as
    // date parts.
    case DatePartSpecifier::DOW:
    case DatePartSpecifier::ISODOW:
    case DatePartSpecifier::DOY:
    case DatePartSpecifier::ISOYEAR:
    case DatePartSpecifier::YEARWEEK:
    case DatePartSpecifier::ERA:
    case DatePartSpecifier::TIMEZONE:
    case DatePartSpecifier::TIMEZONE_HOUR:
    case DatePartSpecifier::TIMEZONE_MINUTE:
    default:
      return "";
  }
}

std::unique_ptr<Expression> DateTruncSimplificationRule::CreateTrunc(
  const BoundConstantExpression& date_part, const BoundConstantExpression& rhs,
  const LogicalType& return_type) {
  std::vector<std::unique_ptr<Expression>> args;
  args.emplace_back(date_part.Copy());
  args.emplace_back(rhs.Copy());
  auto trunc = BindBuiltinScalarExpression(rewriter.context, "date_trunc",
                                           std::move(args));

  // Ensure that the RHS type matches the column type.
  if (trunc->GetReturnType().id() != return_type.id()) {
    trunc = BoundCastExpression::AddDefaultCastToType(std::move(trunc),
                                                      return_type, true);
  }

  if (trunc->IsFoldable()) {
    Value result;
    if (!ExpressionExecutor::TryEvaluateFoldable(rewriter.context, *trunc,
                                                 result)) {
      return trunc;
    }

    return std::make_unique<BoundConstantExpression>(result);
  }

  return trunc;
}

std::unique_ptr<Expression> DateTruncSimplificationRule::CreateTruncAdd(
  const BoundConstantExpression& date_part, const BoundConstantExpression& rhs,
  const LogicalType& return_type) {
  DatePartSpecifier part =
    GetDatePartSpecifier(StringValue::Get(date_part.GetValue()));
  const std::string interval_func_name = DatePartToFunc(part);

  // If the date part cannot be represented as an interval, then we cannot
  // perform the optimization.
  if (interval_func_name.empty()) {
    return nullptr;
  }

  std::vector<std::unique_ptr<Expression>> args1;
  auto constant_param =
    std::make_unique<BoundConstantExpression>(Value::INTEGER(1));
  args1.emplace_back(std::move(constant_param));
  auto interval = BindBuiltinScalarExpression(
    rewriter.context, interval_func_name, std::move(args1));

  std::vector<std::unique_ptr<Expression>> args2;
  args2.emplace_back(rhs.Copy());
  args2.emplace_back(std::move(interval));
  auto add =
    BindBuiltinScalarExpression(rewriter.context, "+", std::move(args2));

  std::vector<std::unique_ptr<Expression>> args3;
  args3.emplace_back(date_part.Copy());
  args3.emplace_back(std::move(add));
  auto trunc = BindBuiltinScalarExpression(rewriter.context, "date_trunc",
                                           std::move(args3));

  // Ensure that the RHS type matches the column type.
  if (trunc->GetReturnType().id() != return_type.id()) {
    trunc = BoundCastExpression::AddDefaultCastToType(std::move(trunc),
                                                      return_type, true);
  }

  if (trunc->IsFoldable()) {
    Value result;
    if (!ExpressionExecutor::TryEvaluateFoldable(rewriter.context, *trunc,
                                                 result)) {
      return trunc;
    }

    return std::make_unique<BoundConstantExpression>(result);
  }

  return trunc;
}

bool DateTruncSimplificationRule::DateIsTruncated(
  const BoundConstantExpression& date_part,
  const BoundConstantExpression& rhs) {
  // If the rhs is null, then the date is "truncated" in the sense that
  // date_trunc(..., NULL) is also NULL.
  if (rhs.GetValue().IsNull()) {
    return true;
  }

  // Create the node date_trunc(date_part, rhs).
  auto trunc = CreateTrunc(date_part, rhs, rhs.GetReturnType());

  Value trunc_result, result;
  if (!ExpressionExecutor::TryEvaluateFoldable(rewriter.context, *trunc,
                                               trunc_result)) {
    return false;
  }
  if (!ExpressionExecutor::TryEvaluateFoldable(rewriter.context, rhs, result)) {
    return false;
  }

  return (result == trunc_result);
}

bool DateTruncSimplificationRule::IsInfinity(const Value& value) {
  if (value.IsNull()) {
    return false;
  }
  switch (value.type().id()) {
    case LogicalTypeId::TIMESTAMP:
    case LogicalTypeId::TIMESTAMP_SEC:
    case LogicalTypeId::TIMESTAMP_MS:
    case LogicalTypeId::TIMESTAMP_NS:
    case LogicalTypeId::TIMESTAMP_TZ:
    case LogicalTypeId::TIMESTAMP_TZ_NS:
      return value == Value::Infinity(value.type()) ||
             value == Value::NegativeInfinity(value.type());
    default:
      return false;
  }
}

std::unique_ptr<Expression> DateTruncSimplificationRule::CopyColumn(
  const BoundColumnRefExpression& column_part, const LogicalType& return_type) {
  return BoundCastExpression::AddCastToType(
    rewriter.context, column_part.Copy(), return_type, true);
}

void DateTruncSimplificationRule::ReplaceDateTruncWithColumn(
  std::unique_ptr<Expression>& column_side,
  std::unique_ptr<Expression>& constant_side,
  const BoundColumnRefExpression& column_part, const LogicalType& return_type) {
  column_side = CopyColumn(column_part, return_type);
  if (constant_side->GetReturnType().id() != return_type.id()) {
    constant_side = CastAndEvaluate(std::move(constant_side), return_type);
  }
}

std::unique_ptr<Expression> DateTruncSimplificationRule::CastAndEvaluate(
  std::unique_ptr<Expression> rhs, const LogicalType& return_type) {
  auto cast = BoundCastExpression::AddDefaultCastToType(std::move(rhs),
                                                        return_type, true);
  if (cast->IsFoldable()) {
    Value result;
    if (!ExpressionExecutor::TryEvaluateFoldable(rewriter.context, *cast,
                                                 result)) {
      return cast;
    }

    return std::make_unique<BoundConstantExpression>(result);
  }

  return cast;
}

}  // namespace duckdb
