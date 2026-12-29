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

#include "server/parser/expression/comparison.hpp"

#include "iresearch/types/decimal.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/overloads.hpp"
#include "server/function/scalar/comparison/row_comparison.hpp"
#include "server/parser/expression/function.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression_binder.hpp"

namespace duckdb {

static bool SwitchVarcharComparison(const LogicalType& type) {
  switch (type.id()) {
    case LogicalTypeId::BOOLEAN:
    case LogicalTypeId::TINYINT:
    case LogicalTypeId::SMALLINT:
    case LogicalTypeId::INTEGER:
    case LogicalTypeId::BIGINT:
    case LogicalTypeId::HUGEINT:
    case LogicalTypeId::FLOAT:
    case LogicalTypeId::DOUBLE:
    case LogicalTypeId::DECIMAL:
    case LogicalTypeId::UTINYINT:
    case LogicalTypeId::USMALLINT:
    case LogicalTypeId::UINTEGER:
    case LogicalTypeId::UBIGINT:
    case LogicalTypeId::UHUGEINT:
    case LogicalTypeId::DATE:
    case LogicalTypeId::TIME:
    case LogicalTypeId::TIMESTAMP_SEC:
    case LogicalTypeId::TIMESTAMP_MS:
    case LogicalTypeId::TIMESTAMP:
    case LogicalTypeId::TIMESTAMP_NS:
    case LogicalTypeId::INTERVAL:
    case LogicalTypeId::TIMESTAMP_TZ:
    case LogicalTypeId::TIMESTAMP_TZ_NS:
    case LogicalTypeId::TIME_TZ:
    case LogicalTypeId::INTEGER_LITERAL:
      return true;
    default:
      return false;
  }
}

static bool IsText(const LogicalType& type) {
  return type.id() == LogicalTypeId::STRING_LITERAL ||
         (type.id() == LogicalTypeId::VARCHAR && !type.IsNamed());
}

bool BoundComparisonExpression::TryBindComparison(
  ClientContext& context, const LogicalType& left_type,
  const LogicalType& right_type, LogicalType& result_type,
  ExpressionType comparison_type) {
  if (left_type.id() == LogicalTypeId::ENUM && IsText(right_type)) {
    result_type = left_type;
    return true;
  }
  if (right_type.id() == LogicalTypeId::ENUM && IsText(left_type)) {
    result_type = right_type;
    return true;
  }
  LogicalType res;
  const auto is_equality = [&]() -> bool {
    switch (comparison_type) {
      case ExpressionType::COMPARE_EQUAL:
      case ExpressionType::COMPARE_NOTEQUAL:
      case ExpressionType::COMPARE_IN:
      case ExpressionType::COMPARE_NOT_IN:
      case ExpressionType::COMPARE_DISTINCT_FROM:
      case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
        return true;
      default:
        return false;
    }
  }();
  if (is_equality) {
    res = LogicalType::ForceMaxLogicalType(context, left_type, right_type);
  } else {
    if (!LogicalType::TryGetMaxLogicalType(context, left_type, right_type,
                                           res)) {
      return false;
    }
  }
  switch (res.id()) {
    case LogicalTypeId::DECIMAL: {
      // result is a decimal: we need the maximum width and the maximum scale
      // over width
      std::vector<LogicalType> argument_types = {left_type, right_type};
      uint8_t max_width = 0, max_scale = 0, max_width_over_scale = 0;
      for (idx_t i = 0; i < argument_types.size(); i++) {
        uint8_t width, scale;
        auto can_convert = argument_types[i].GetDecimalProperties(width, scale);
        if (!can_convert) {
          result_type = res;
          return true;
        }
        max_width = std::max<uint8_t>(width, max_width);
        max_scale = std::max<uint8_t>(scale, max_scale);
        max_width_over_scale =
          std::max<uint8_t>(width - scale, max_width_over_scale);
      }
      max_width =
        std::max<uint8_t>(max_scale + max_width_over_scale, max_width);
      if (max_width > Decimal::MAX_WIDTH_DECIMAL) {
        // target width does not fit in decimal: truncate the scale (if
        // possible) to try and make it fit
        max_width = Decimal::MAX_WIDTH_DECIMAL;
      }
      res = LogicalType::DECIMAL(max_width, max_scale);
      break;
    }
    case LogicalTypeId::VARCHAR:
      // for comparison with strings, we prefer to bind to the numeric types
      if (left_type.id() != LogicalTypeId::VARCHAR &&
          SwitchVarcharComparison(left_type)) {
        res = LogicalType::NormalizeType(left_type);
      } else if (right_type.id() != LogicalTypeId::VARCHAR &&
                 SwitchVarcharComparison(right_type)) {
        res = LogicalType::NormalizeType(right_type);
      } else {
        // else: check if collations are compatible
        auto left_collation = StringType::GetCollation(left_type);
        auto right_collation = StringType::GetCollation(right_type);
        if (!left_collation.empty() && !right_collation.empty() &&
            left_collation != right_collation) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_COLLATION_MISMATCH),
            ERR_MSG("Cannot combine types with different collation!"));
        }
        if (res.IsNamed() &&
            !(left_collation.empty() && right_collation.empty())) {
          res = left_collation.empty() ? right_type : left_type;
        }
      }
      break;
    default:
      break;
  }
  result_type = res;
  return true;
}

LogicalType BoundComparisonExpression::BindComparison(
  ClientContext& context, const LogicalType& left_type,
  const LogicalType& right_type, ExpressionType comparison_type) {
  LogicalType result_type;
  if (!BoundComparisonExpression::TryBindComparison(
        context, left_type, right_type, result_type, comparison_type)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
      ERR_MSG("Cannot mix values of type ", left_type.ToString(), " and ",
              right_type.ToString(), " - an explicit cast is required"));
  }
  return result_type;
}

LogicalType ExpressionBinder::GetExpressionReturnType(const Expression& expr) {
  return ToLogicalType(ArgumentTypeOf({}, expr));
}

void ExpressionBinder::CompareAsOneType(
  const ParsedExpression& expr, std::span<std::unique_ptr<Expression>> sides,
  std::string_view clause, CollationType collations) {
  LogicalType common(LogicalTypeId::INVALID);
  for (const auto& side : sides) {
    if (side->GetReturnType().id() != LogicalTypeId::ENUM) {
      continue;
    }
    const auto type = side->GetReturnType().Base();
    if (type == common) {
      continue;
    }
    if (common.id() == LogicalTypeId::ENUM) {
      common = LogicalType::VARCHAR;
      break;
    }
    common = type;
  }
  for (const auto& side : sides) {
    if (side->GetReturnType().id() == LogicalTypeId::ENUM) {
      continue;
    }
    const auto type = GetExpressionReturnType(*side);
    if (common.id() == LogicalTypeId::INVALID) {
      common = type;
    } else if (!BoundComparisonExpression::TryBindComparison(
                 context, common, type, common, expr.GetExpressionType())) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
                      ERR_MSG("Cannot mix values of type ", common.ToString(),
                              " and ", type.ToString(), " in ", clause,
                              " clause - an explicit cast is required"),
                      CURSOR_POS(expr.GetQueryLocation()));
    }
  }
  for (auto& side : sides) {
    side = BoundCastExpression::AddCastToType(
      binder, std::move(side), common, common.id() == LogicalTypeId::ENUM);
    PushCollation(context, side, common, collations);
  }
}

bool ExpressionBinder::PrepareComparison(
  ExpressionType comparison_type, std::unique_ptr<Expression>& left,
  std::unique_ptr<Expression>& right,
  std::unique_ptr<irs::pg::SqlErrorData>& error) {
  auto left_sql_type = ExpressionBinder::GetExpressionReturnType(*left);
  auto right_sql_type = ExpressionBinder::GetExpressionReturnType(*right);
  // cast the input types to the same type
  // now obtain the result type of the input types
  LogicalType input_type;
  if (!BoundComparisonExpression::TryBindComparison(
        context, left_sql_type, right_sql_type, input_type, comparison_type)) {
    error = std::make_unique<irs::pg::SqlErrorData>(SQL_ERROR_DATA(
      ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
      ERR_MSG("Cannot compare values of type ", left_sql_type.ToString(),
              " and type ", right_sql_type.ToString(),
              " - an explicit cast is required")));
    return false;
  }
  if (input_type.id() == LogicalTypeId::ENUM &&
      left_sql_type != right_sql_type &&
      ComparisonAcceptsNulls(comparison_type)) {
    input_type = LogicalType::VARCHAR;
  }
  // add casts (if necessary)
  left =
    BoundCastExpression::AddCastToType(binder, std::move(left), input_type,
                                       input_type.id() == LogicalTypeId::ENUM);
  right =
    BoundCastExpression::AddCastToType(binder, std::move(right), input_type,
                                       input_type.id() == LogicalTypeId::ENUM);

  const auto collation_type = ComparisonCollationType(comparison_type);
  PushCollation(context, left, input_type, collation_type);
  PushCollation(context, right, input_type, collation_type);
  return true;
}

namespace {

bool ComparesAsRow(const Expression& expr) {
  return expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
         downCast<BoundFunctionExpression>(expr).Function().GetName() == "row";
}

bool IsRowOf(const ComparisonExpression& comparison,
             const ParsedExpression& side) {
  return side.GetExpressionClass() == ExpressionClass::FUNCTION &&
         side.scope == comparison.scope &&
         downCast<FunctionExpression>(side).FunctionName() == "row";
}

std::unique_ptr<Expression> CompareValues(
  ExpressionBinder& binder, ExpressionType type,
  std::unique_ptr<Expression> left, std::unique_ptr<Expression> right,
  std::unique_ptr<irs::pg::SqlErrorData>& error) {
  return binder.PrepareComparison(type, left, right, error)
           ? BoundComparisonExpression::Create(type, std::move(left),
                                               std::move(right))
           : nullptr;
}

bool IsRowComparison(ExpressionType type) {
  switch (type) {
    case ExpressionType::COMPARE_EQUAL:
    case ExpressionType::COMPARE_NOTEQUAL:
    case ExpressionType::COMPARE_LESSTHAN:
    case ExpressionType::COMPARE_GREATERTHAN:
    case ExpressionType::COMPARE_LESSTHANOREQUALTO:
    case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
      return true;
    default:
      return false;
  }
}

std::unique_ptr<Expression> CreateRowComparison(
  ExpressionBinder& binder, ExpressionType type,
  std::vector<std::unique_ptr<Expression>>& left,
  std::vector<std::unique_ptr<Expression>>& right,
  std::unique_ptr<irs::pg::SqlErrorData>& error) {
  if (left.size() != right.size()) {
    error = std::make_unique<irs::pg::SqlErrorData>(
      SQL_ERROR_DATA(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                     ERR_MSG("unequal number of entries in row expressions")));
    return nullptr;
  }
  if (left.empty()) {
    error = std::make_unique<irs::pg::SqlErrorData>(
      SQL_ERROR_DATA(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                     ERR_MSG("cannot compare rows of zero length")));
    return nullptr;
  }
  for (idx_t i = 0; i < left.size(); i++) {
    if (!binder.PrepareComparison(type, left[i], right[i], error)) {
      return nullptr;
    }
  }
  return RowComparison::Create(type, std::move(left), std::move(right));
}

}  // namespace

//! Unify the types of two bound operands and build the bound comparison over
//! them. Returns nullptr and sets the error if the two types cannot be
//! compared.
std::unique_ptr<Expression> ExpressionBinder::CreateBoundComparison(
  ExpressionType comparison_type, std::unique_ptr<Expression> left,
  std::unique_ptr<Expression> right,
  std::unique_ptr<irs::pg::SqlErrorData>& error) {
  if (IsRowComparison(comparison_type) && ComparesAsRow(*left) &&
      ComparesAsRow(*right)) {
    return CreateRowComparison(
      *this, comparison_type,
      downCast<BoundFunctionExpression>(*left).GetChildrenMutable(),
      downCast<BoundFunctionExpression>(*right).GetChildrenMutable(), error);
  }
  return CompareValues(*this, comparison_type, std::move(left),
                       std::move(right), error);
}

BindResult ExpressionBinder::BindExpression(ComparisonExpression& expr,
                                            idx_t depth) {
  // first try to bind the children of the case expression
  std::unique_ptr<irs::pg::SqlErrorData> error;
  const bool of_rows =
    IsRowOf(expr, expr.Left()) && IsRowOf(expr, expr.Right());
  auto left = BindChild(expr.LeftMutable(), depth, error);
  auto right = BindChild(expr.RightMutable(), depth, error);
  if (error) {
    return BindResult(std::move(error));
  }

  auto result =
    of_rows ? CreateBoundComparison(expr.GetExpressionType(), std::move(left),
                                    std::move(right), error)
            : CompareValues(*this, expr.GetExpressionType(), std::move(left),
                            std::move(right), error);
  if (!result) {
    SetLocation(*error, expr);
    return BindResult(std::move(error));
  }
  return BindResult(std::move(result));
}

}  // namespace duckdb
