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

#include "server/planner/filter/expression_filter.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <vector>

#include "iresearch/formats/column/filter/zonemap_checker.hpp"
#include "iresearch/formats/column/output.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/arg_properties.hpp"
#include "server/function/scalar/string/functions.hpp"
#include "server/function/scalar/tablefilter/filters.hpp"
#include "server/function/scalar_function.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/conjunction.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/operator.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/filter/compile_zonemap.hpp"
#include "server/planner/filter/state.hpp"

namespace duckdb {

const ExpressionFilter& ExpressionFilter::GetExpressionFilter(
  const TableFilter& filter, const char* context) {
  D_ASSERT(filter.filter_type == TableFilterType::EXPRESSION_FILTER);
  if (filter.filter_type != TableFilterType::EXPRESSION_FILTER) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG(context, " expected ExpressionFilter"));
  }
  return downCast<ExpressionFilter>(filter);
}

ExpressionFilter& ExpressionFilter::GetExpressionFilter(TableFilter& filter,
                                                        const char* context) {
  D_ASSERT(filter.filter_type == TableFilterType::EXPRESSION_FILTER);
  if (filter.filter_type != TableFilterType::EXPRESSION_FILTER) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG(context, " expected ExpressionFilter"));
  }
  return downCast<ExpressionFilter>(filter);
}

std::unique_ptr<Expression> ExpressionFilter::CreateInExpression(
  std::unique_ptr<Expression> column, std::vector<Value> values) {
  auto result = std::make_unique<BoundOperatorExpression>(
    ExpressionType::COMPARE_IN, LogicalType::BOOLEAN);
  result->GetChildrenMutable().push_back(std::move(column));
  for (auto& value : values) {
    result->GetChildrenMutable().push_back(
      std::make_unique<BoundConstantExpression>(std::move(value)));
  }
  return std::move(result);
}

std::unique_ptr<ExpressionFilter> ExpressionFilter::CreateComparisonFilter(
  ExpressionType comparison_type, Value constant) {
  auto column =
    std::make_unique<BoundReferenceExpression>(constant.type(), 0ULL);
  auto comparison = BoundComparisonExpression::Create(
    comparison_type, std::move(column),
    std::make_unique<BoundConstantExpression>(std::move(constant)));
  return std::make_unique<ExpressionFilter>(std::move(comparison));
}

namespace {

bool IsCharacterLength(const Identifier& name) {
  return name == LengthFun::Name || name == LenFun::Name ||
         name == CharLengthFun::Name || name == CharacterLengthFun::Name;
}

}  // namespace

std::optional<ExpressionFilter::ColumnFunction>
ExpressionFilter::GetColumnFunction(const Expression& expr) {
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
    return std::nullopt;
  }
  auto& function = downCast<BoundFunctionExpression>(expr);
  auto& children = function.GetChildren();
  if (children.empty()) {
    return std::nullopt;
  }
  auto& input = *children[0];
  const auto input_type = input.GetReturnType().id();
  const auto& name = function.Function().GetName();
  if (children.size() == 1) {
    const bool blob = input_type == LogicalTypeId::BLOB;
    if ((!blob && input_type != LogicalTypeId::VARCHAR) ||
        function.GetReturnType().id() != LogicalTypeId::BIGINT) {
      return std::nullopt;
    }
    const bool characters = IsCharacterLength(name);
    if (name == OctetLengthFun::Name || name == StrlenFun::Name ||
        (blob && characters)) {
      return ColumnFunction{irs::ColumnOutput::ByteLength, &input};
    }
    if (characters) {
      return ColumnFunction{irs::ColumnOutput::CharLength, &input};
    }
    return std::nullopt;
  }
  const bool left = name == "left";
  if (input_type != LogicalTypeId::VARCHAR ||
      children.size() != (left ? 2 : 3) ||
      (!left && name != SubstringFun::Name && name != SubstrFun::Name)) {
    return std::nullopt;
  }
  int64_t arguments[2] = {};
  for (idx_t i = 1; i < children.size(); i++) {
    const auto value = BoundConstantExpression::TryGetInt64(*children[i]);
    if (!value) {
      return std::nullopt;
    }
    arguments[i - 1] = *value;
  }
  return ColumnFunction{irs::ColumnOutput::Substring, &input,
                        left ? 1 : arguments[0], arguments[left ? 0 : 1]};
}

std::optional<ExpressionFilter::LengthComparison>
ExpressionFilter::GetLengthComparison(const Expression& expr) {
  if (!BoundComparisonExpression::IsComparison(expr) ||
      !IsPlainComparison(expr.GetExpressionType())) {
    return std::nullopt;
  }
  auto [input, right, comparison] =
    BoundComparisonExpression::ConstantOnTheRight(
      downCast<BoundFunctionExpression>(expr));
  auto& type = input.GetReturnType();
  const auto* value = BoundConstantExpression::TryGetNotNull(right);
  if (!value || value->type() != type) {
    return std::nullopt;
  }
  std::optional<ColumnFunction> function;
  int64_t constant = 0;
  if (type == LogicalType::VARCHAR || type == LogicalType::BLOB) {
    if (!StringValue::Get(*value).empty()) {
      return std::nullopt;
    }
    function = ColumnFunction{irs::ColumnOutput::ByteLength, &input};
  } else if (type == LogicalType::BIGINT) {
    function = GetColumnFunction(input);
    constant = BigIntValue::Get(*value);
  }
  if (!function) {
    return std::nullopt;
  }
  if ((comparison == ExpressionType::COMPARE_LESSTHAN && constant == 1) ||
      (comparison == ExpressionType::COMPARE_LESSTHANOREQUALTO &&
       constant == 0)) {
    comparison = ExpressionType::COMPARE_EQUAL;
    constant = 0;
  } else if ((comparison == ExpressionType::COMPARE_GREATERTHANOREQUALTO &&
              constant == 1) ||
             (comparison == ExpressionType::COMPARE_NOTEQUAL &&
              constant == 0)) {
    comparison = ExpressionType::COMPARE_GREATERTHAN;
    constant = 0;
  }
  return LengthComparison{*function, comparison, constant};
}

bool ExpressionFilter::IsSimpleFilterColumnRef(const Expression& expr) {
  return expr.GetExpressionClass() == ExpressionClass::BOUND_REF ||
         expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF;
}

optional_ptr<const BoundConstantExpression>
ExpressionFilter::TryGetColumnConstantComparison(
  const BoundFunctionExpression& comparison, ExpressionType& comparison_type) {
  const auto [column, constant, type] =
    BoundComparisonExpression::ConstantOnTheRight(comparison);
  comparison_type = comparison.GetExpressionType();
  if (!IsSimpleFilterColumnRef(column) ||
      constant.GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
    return nullptr;
  }
  comparison_type = type;
  return downCast<BoundConstantExpression>(constant);
}

static bool IsOptionalInternalFunction(const BoundFunctionExpression& func) {
  return func.Function().GetName() == OptionalFilterScalarFun::NAME ||
         func.Function().GetName() == SelectivityOptionalFilterScalarFun::NAME;
}

static bool IsNonSelectivityOptionalInternalFunction(
  const BoundFunctionExpression& func) {
  return func.Function().GetName() == OptionalFilterScalarFun::NAME;
}

static bool IsOptionalExpressionInternal(const Expression& expr,
                                         bool recurse_through_and,
                                         bool include_selectivity_optional) {
  if (expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
    auto& func = downCast<BoundFunctionExpression>(expr);
    return include_selectivity_optional
             ? IsOptionalInternalFunction(func)
             : IsNonSelectivityOptionalInternalFunction(func);
  }
  if (!recurse_through_and ||
      expr.GetExpressionClass() != ExpressionClass::BOUND_CONJUNCTION ||
      expr.GetExpressionType() != ExpressionType::CONJUNCTION_AND) {
    return false;
  }
  auto& conj = downCast<BoundConjunctionExpression>(expr);
  if (conj.GetChildren().empty()) {
    return false;
  }
  for (auto& child : conj.GetChildren()) {
    if (!IsOptionalExpressionInternal(*child, true,
                                      include_selectivity_optional)) {
      return false;
    }
  }
  return true;
}

static bool ContainsInternalTableFilterFunction(const Expression& expr) {
  if (expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
    auto& func = downCast<BoundFunctionExpression>(expr);
    if (TableFilterFunctions::IsTableFilterFunction(func.Function())) {
      return true;
    }
    auto optional_child = ExpressionFilter::GetOptionalFilterChild(func);
    if (optional_child &&
        ContainsInternalTableFilterFunction(*optional_child)) {
      return true;
    }
  }
  return ExpressionIterator::AnyChild(expr,
                                      ContainsInternalTableFilterFunction);
}

static std::unique_ptr<Expression> UnwrapOptionalFiltersForConstantEvaluation(
  const Expression& expr) {
  if (expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
    auto& func = downCast<BoundFunctionExpression>(expr);
    if (IsOptionalInternalFunction(func) && func.BindInfo()) {
      auto optional_child = ExpressionFilter::GetOptionalFilterChild(func);
      return optional_child
               ? UnwrapOptionalFiltersForConstantEvaluation(*optional_child)
               : std::make_unique<BoundConstantExpression>(
                   Value::BOOLEAN(true));
    }
  }
  auto result = expr.Copy();
  ExpressionIterator::EnumerateChildren(
    *result, [&](std::unique_ptr<Expression>& child) {
      child = UnwrapOptionalFiltersForConstantEvaluation(*child);
    });
  return result;
}

bool ExpressionFilter::EvaluateWithConstant(ClientContext& context,
                                            const Value& val) const {
  auto constant_eval_expr = UnwrapOptionalFiltersForConstantEvaluation(*expr);
  ExpressionExecutor executor(context, *constant_eval_expr);
  return EvaluateWithConstant(executor, val);
}

bool ExpressionFilter::EvaluateWithConstant(ExpressionExecutor& executor,
                                            const Value& val) const {
  DataChunk input;
  input.data.emplace_back(val, count_t(1));

  SelectionVector sel(1);

  idx_t count = executor.SelectExpression(input, sel);
  return count > 0;
}

FilterPropagateResult ExpressionFilter::CheckStatistics(
  ClientContext& context, const BaseStatistics& stats) const {
  return CompileZonemapChecker(*expr)->Check(stats, context);
}

FilterPropagateResult ExpressionFilter::CheckStatistics(
  const BaseStatistics& stats, TableFilterState& state) const {
  return state.zonemap_checker->Check(
    stats, &downCast<ExpressionFilterState>(state).context);
}

bool ExpressionFilter::HoldsForAllButNull(const BaseStatistics& stats,
                                          TableFilterState& state) const {
  auto valid_stats = stats.Copy();
  valid_stats.Set(StatsInfo::CANNOT_HAVE_NULL_VALUES);
  return CheckStatistics(valid_stats, state) ==
           FilterPropagateResult::FILTER_ALWAYS_TRUE &&
         !expr->CanThrow() &&
         !EvaluateWithConstant(
           downCast<ExpressionFilterState>(state).Evaluator(),
           Value(stats.GetType()));
}

static bool CanDeriveExpressionStatistics(const Expression& expr) {
  switch (expr.GetExpressionClass()) {
    case ExpressionClass::BOUND_COLUMN_REF:
    case ExpressionClass::BOUND_REF:
      return true;
    case ExpressionClass::BOUND_CONSTANT:
      return !downCast<BoundConstantExpression>(expr).GetValue().IsNull();
    case ExpressionClass::BOUND_FUNCTION: {
      const auto& func = downCast<BoundFunctionExpression>(expr);
      if (BoundCastExpression::IsCast(func)) {
        return BoundCastExpression::GetBoundCast(func)
                 .HasStatisticsCallback() &&
               CanDeriveExpressionStatistics(BoundCastExpression::Child(func));
      }
      if (func.Function().HasStatisticsCallback()) {
        for (const auto& child : func.GetChildren()) {
          if (!CanDeriveExpressionStatistics(*child)) {
            return false;
          }
        }
        return true;
      }
      if (!func.Function().HasArgProperties() || func.GetChildren().empty() ||
          BaseStatistics::GetStatsType(func.GetReturnType()) !=
            StatisticsType::NUMERIC_STATS ||
          func.GetReturnType().InternalType() == PhysicalType::BOOL) {
        return false;
      }
      for (idx_t child_idx = 0; child_idx < func.GetChildren().size();
           ++child_idx) {
        const auto& child = *func.GetChildren()[child_idx];
        if (child.IsFoldable()) {
          continue;
        }
        if (!IsKnownMonotonic(
              func.Function().GetArgProperties(child_idx).monotonicity) ||
            !CanDeriveExpressionStatistics(child)) {
          return false;
        }
      }
      return true;
    }
    default:
      return false;
  }
}

static bool CanPropagateExpressionStatisticsInternal(const Expression& expr) {
  if (BoundComparisonExpression::IsComparison(expr)) {
    if (!IsPlainComparison(expr.GetExpressionType())) {
      return false;
    }
    const auto& comparison = downCast<BoundFunctionExpression>(expr);
    return CanDeriveExpressionStatistics(
             BoundComparisonExpression::Left(comparison)) &&
           CanDeriveExpressionStatistics(
             BoundComparisonExpression::Right(comparison));
  }
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_CONJUNCTION) {
    return false;
  }
  const auto& conjunction = downCast<BoundConjunctionExpression>(expr);
  if ((conjunction.GetExpressionType() != ExpressionType::CONJUNCTION_AND &&
       conjunction.GetExpressionType() != ExpressionType::CONJUNCTION_OR) ||
      conjunction.GetChildren().empty()) {
    return false;
  }
  for (const auto& child : conjunction.GetChildren()) {
    if (!CanPropagateExpressionStatisticsInternal(*child)) {
      return false;
    }
  }
  return true;
}

bool ExpressionFilter::CanPropagateExpressionStatistics(
  const Expression& expr) {
  return expr.IsConsistent() && !expr.CanThrow() &&
         CanPropagateExpressionStatisticsInternal(expr);
}

bool ExpressionFilter::ContainsInternalFunction(const Expression& expr,
                                                const std::string& func_name) {
  if (expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
    auto& func = downCast<BoundFunctionExpression>(expr);
    if (func.Function().GetName() == func_name) {
      return true;
    }
    auto optional_child = GetOptionalFilterChild(func);
    if (optional_child &&
        ContainsInternalFunction(*optional_child, func_name)) {
      return true;
    }
  }
  return ExpressionIterator::AnyChild(expr, [&](const Expression& child) {
    return ContainsInternalFunction(child, func_name);
  });
}

bool ExpressionFilter::IsOptionalExpression(const Expression& expr) {
  return IsOptionalExpressionInternal(expr, true, true);
}

bool ExpressionFilter::IsRootOptionalExpression(const Expression& expr) {
  return IsOptionalExpressionInternal(expr, false, true);
}

optional_ptr<const Expression> ExpressionFilter::GetOptionalFilterChild(
  const Expression& expr) {
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
    return nullptr;
  }
  auto& func = downCast<BoundFunctionExpression>(expr);
  if (!func.BindInfo() || !IsOptionalInternalFunction(func)) {
    return nullptr;
  }
  return downCast<OptionalFilterFunctionData>(*func.BindInfo())
    .child_filter_expr.get();
}

bool ExpressionFilter::IsOptionalFilter(const TableFilter& filter) {
  auto& expr_filter =
    GetExpressionFilter(filter, "ExpressionFilter::IsOptionalFilter");
  return IsOptionalExpression(*expr_filter.expr);
}

bool ExpressionFilter::IsRootOptionalFilter(const TableFilter& filter) {
  auto& expr_filter =
    GetExpressionFilter(filter, "ExpressionFilter::IsRootOptionalFilter");
  return IsRootOptionalExpression(*expr_filter.expr);
}

bool ExpressionFilter::IsRootNonSelectivityOptionalFilter(
  const TableFilter& filter) {
  auto& expr_filter = GetExpressionFilter(
    filter, "ExpressionFilter::IsRootNonSelectivityOptionalFilter");
  return IsOptionalExpressionInternal(*expr_filter.expr, false, false);
}

static std::shared_ptr<DynamicFilterData> TryGetRootDynamicFilterData(
  const Expression& expr) {
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
    return nullptr;
  }
  auto& func = downCast<BoundFunctionExpression>(expr);
  if (func.Function().GetName() != DynamicFilterScalarFun::NAME ||
      !func.BindInfo()) {
    return nullptr;
  }
  return downCast<DynamicFilterFunctionData>(*func.BindInfo()).filter_data;
}

static std::shared_ptr<DynamicFilterData> TryGetOptionalDynamicFilterData(
  const Expression& expr) {
  if (expr.GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
    for (auto& child :
         downCast<BoundConjunctionExpression>(expr).GetChildren()) {
      auto filter_data = TryGetOptionalDynamicFilterData(*child);
      if (filter_data) {
        return filter_data;
      }
    }
    return nullptr;
  }
  auto optional_child = ExpressionFilter::GetOptionalFilterChild(expr);
  return optional_child ? TryGetRootDynamicFilterData(*optional_child)
                        : nullptr;
}

std::shared_ptr<DynamicFilterData>
ExpressionFilter::GetOptionalDynamicFilterData(const TableFilter& filter) {
  auto& expr_filter = GetExpressionFilter(
    filter, "ExpressionFilter::GetOptionalDynamicFilterData");
  return TryGetOptionalDynamicFilterData(*expr_filter.expr);
}

std::shared_ptr<DynamicFilterData>
ExpressionFilter::GetOptionalDynamicFilterData(const Expression& expr) {
  return TryGetOptionalDynamicFilterData(expr);
}

std::string ExpressionFilter::InternalFunctionToString(
  const std::string& func_name, optional_ptr<FunctionData> bind_data,
  const std::string& column_name) {
  if (func_name == BloomFilterScalarFun::NAME) {
    auto& data = downCast<BloomFilterFunctionData>(*bind_data);
    return BloomFilterScalarFun::ToString(column_name, data.key_column_name);
  } else if (func_name == PrefixRangeScalarFun::NAME) {
    auto& data = downCast<PrefixRangeFunctionData>(*bind_data);
    return PrefixRangeScalarFun::ToString(column_name, data.key_column_name);
  } else if (func_name == DynamicFilterScalarFun::NAME) {
    optional_ptr<const DynamicFilterData> filter_data;
    if (bind_data) {
      filter_data =
        downCast<DynamicFilterFunctionData>(*bind_data).filter_data.get();
    }
    return DynamicFilterScalarFun::ToString(column_name, filter_data);
  } else if (func_name == OptionalFilterScalarFun::NAME ||
             func_name == SelectivityOptionalFilterScalarFun::NAME) {
    std::string child_filter_string;
    if (bind_data) {
      auto& data = downCast<OptionalFilterFunctionData>(*bind_data);
      if (data.child_filter_expr) {
        child_filter_string =
          ExpressionToFriendlyString(*data.child_filter_expr, column_name);
      }
    }
    return OptionalFilterScalarFun::ToString(child_filter_string);
  }
  return std::string();
}

std::string ExpressionFilter::ExpressionToFriendlyString(
  const Expression& expression, const std::string& column_name) {
  if (expression.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
    auto& func_expr = downCast<BoundFunctionExpression>(expression);
    auto result = InternalFunctionToString(
      func_expr.Function().GetName().GetIdentifierName(), func_expr.BindInfo(),
      column_name);
    if (!result.empty()) {
      return result;
    }
  }
  if (expression.GetExpressionClass() == ExpressionClass::BOUND_CONJUNCTION) {
    auto& conj = downCast<BoundConjunctionExpression>(expression);
    if (ContainsInternalTableFilterFunction(expression)) {
      return absl::StrCat(
        "(",
        absl::StrJoin(
          conj.GetChildren(),
          conj.GetExpressionType() == ExpressionType::CONJUNCTION_AND ? " AND "
                                                                      : " OR ",
          [&](std::string* out, const std::unique_ptr<Expression>& child) {
            out->append(ExpressionToFriendlyString(*child, column_name));
          }),
        ")");
    }
  }
  // Default: use standard expression ToString with column name substitution
  auto expr_copy = expression.Copy();
  auto name_expr = std::make_unique<BoundReferenceExpression>(
    Identifier(column_name), LogicalType::INVALID, 0ULL);
  ReplaceExpressionRecursive(expr_copy, *name_expr, ExpressionType::BOUND_REF);
  return expr_copy->ToString();
}

void ExpressionFilter::ReplaceExpressionRecursive(
  std::unique_ptr<Expression>& expr, const Expression& column,
  ExpressionType replace_type) {
  if (expr->GetExpressionType() == replace_type) {
    expr = column.Copy();
    return;
  }
  ExpressionIterator::EnumerateChildren(
    *expr, [&](std::unique_ptr<Expression>& child) {
      ReplaceExpressionRecursive(child, column, replace_type);
    });
}

std::unique_ptr<Expression> ExpressionFilter::ToExpression(
  const Expression& column) const {
  D_ASSERT(column_indexes.empty());
  auto expr_copy = expr->Copy();
  ReplaceExpressionRecursive(expr_copy, column);
  return expr_copy;
}

}  // namespace duckdb
