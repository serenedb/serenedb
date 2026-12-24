#include "iresearch/catalog/catalog.hpp"
#include "iresearch/common/enums/sql_compatibility.hpp"
#include "iresearch/function/scalar/row_comparison.hpp"
#include "iresearch/parser/expression/comparison_expression.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_comparison_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression/bound_parameter_expression.hpp"
#include "iresearch/planner/expression_binder.hpp"
#include "iresearch/catalog/catalog_entry/collate_catalog_entry.hpp"

#include "iresearch/function/scalar/string_functions.hpp"

#include "iresearch/common/types/decimal.hpp"
#include "iresearch/planner/collation_binding.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

bool ExpressionBinder::PushCollation(ClientContext &context, std::unique_ptr<Expression> &source,
                                     const LogicalType &sql_type, CollationType type) {
	return CollationBinding::PushCollation(context, source, sql_type, type);
}

CollationType ExpressionBinder::ComparisonCollationType(ExpressionType comparison_type) {
	switch (comparison_type) {
	case ExpressionType::COMPARE_EQUAL:
	case ExpressionType::COMPARE_NOTEQUAL:
	case ExpressionType::COMPARE_DISTINCT_FROM:
	case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
		return CollationType::EQUALITY_COLLATIONS;
	default:
		return CollationType::ALL_COLLATIONS;
	}
}

void ExpressionBinder::TestCollation(ClientContext &context, const std::string &collation) {
	std::unique_ptr<Expression> expr = std::make_unique<BoundConstantExpression>(Value(""));
	PushCollation(context, expr, LogicalType::VARCHAR_COLLATION(collation));
}

static bool SwitchVarcharComparison(const LogicalType &type) {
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

bool BoundComparisonExpression::TryBindComparison(ClientContext &context, const LogicalType &left_type,
                                                  const LogicalType &right_type, LogicalType &result_type,
                                                  ExpressionType comparison_type) {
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
		if (!LogicalType::TryGetMaxLogicalType(context, left_type, right_type, res)) {
			return false;
		}
	}
	switch (res.id()) {
	case LogicalTypeId::DECIMAL: {
		// result is a decimal: we need the maximum width and the maximum scale over width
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
			max_width_over_scale = std::max<uint8_t>(width - scale, max_width_over_scale);
		}
		max_width = std::max<uint8_t>(max_scale + max_width_over_scale, max_width);
		if (max_width > Decimal::MAX_WIDTH_DECIMAL) {
			// target width does not fit in decimal: truncate the scale (if possible) to try and make it fit
			max_width = Decimal::MAX_WIDTH_DECIMAL;
		}
		res = LogicalType::DECIMAL(max_width, max_scale);
		break;
	}
	case LogicalTypeId::VARCHAR:
		// for comparison with strings, we prefer to bind to the numeric types
		if (left_type.id() != LogicalTypeId::VARCHAR && SwitchVarcharComparison(left_type)) {
			res = LogicalType::NormalizeType(left_type);
		} else if (right_type.id() != LogicalTypeId::VARCHAR && SwitchVarcharComparison(right_type)) {
			res = LogicalType::NormalizeType(right_type);
		} else {
			// else: check if collations are compatible
			auto left_collation = StringType::GetCollation(left_type);
			auto right_collation = StringType::GetCollation(right_type);
			if (!left_collation.empty() && !right_collation.empty() && left_collation != right_collation) {
				throw BinderException("Cannot combine types with different collation!");
			}
		}
		break;
	default:
		break;
	}
	result_type = res;
	return true;
}

LogicalType BoundComparisonExpression::BindComparison(ClientContext &context, const LogicalType &left_type,
                                                      const LogicalType &right_type, ExpressionType comparison_type) {
	LogicalType result_type;
	if (!BoundComparisonExpression::TryBindComparison(context, left_type, right_type, result_type, comparison_type)) {
		throw BinderException("Cannot mix values of type %s and %s - an explicit cast is required",
		                      left_type.ToString(), right_type.ToString());
	}
	return result_type;
}

optional_ptr<const Value> ExpressionBinder::UntypedConstant(const Expression &expr) {
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_CONSTANT ||
	    expr.GetReturnType() != LogicalTypeId::VARCHAR ||
	    !StringType::GetCollation(expr.GetReturnType()).empty()) {
		return nullptr;
	}
	return expr.Cast<BoundConstantExpression>().GetValue();
}

optional_ptr<const Value> ExpressionBinder::UntypedConstant(const BoundStatement &statement, idx_t column) {
	const auto &plan = *statement.plan;
	if (plan.type != LogicalOperatorType::LOGICAL_PROJECTION || plan.expressions.size() != statement.types.size()) {
		return nullptr;
	}
	return UntypedConstant(*plan.expressions[column]);
}

bool ExpressionBinder::ReadsAs(ClientContext &context, const Value &constant, const LogicalType &type) {
	if (constant.IsNull() || type == LogicalTypeId::VARCHAR || !type.IsComplete()) {
		return true;
	}
	const bool any_size = type.id() == LogicalTypeId::ARRAY && ArrayType::IsAnySize(type);
	return constant.TryCastAs(context, any_size ? ArrayType::ConvertToList(type) : type).has_value();
}

LogicalType ExpressionBinder::GetExpressionReturnType(const Expression &expr) {
	if (UntypedConstant(expr)) {
		return LogicalTypeId::STRING_LITERAL;
	}
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT && expr.GetReturnType().IsIntegral()) {
		auto &constant = expr.Cast<BoundConstantExpression>();
		if (!constant.GetValue().IsNull()) {
			return LogicalType::INTEGER_LITERAL(constant.GetValue());
		}
	}
	return expr.GetReturnType();
}

bool ExpressionBinder::PrepareComparison(ExpressionType comparison_type, std::unique_ptr<Expression> &left,
                                         std::unique_ptr<Expression> &right, ErrorData &error) {
	auto left_sql_type = ExpressionBinder::GetExpressionReturnType(*left);
	auto right_sql_type = ExpressionBinder::GetExpressionReturnType(*right);
	// cast the input types to the same type
	// now obtain the result type of the input types
	LogicalType input_type;
	if (!BoundComparisonExpression::TryBindComparison(context, left_sql_type, right_sql_type, input_type,
	                                                  comparison_type)) {
		error = ErrorData(ExceptionType::BINDER,
		                  absl::StrCat("Cannot compare values of type ", left_sql_type.ToString(), " and type ",
		                               right_sql_type.ToString(), " - an explicit cast is required"));
		return false;
	}
	if (input_type.id() == LogicalTypeId::ENUM && left_sql_type != right_sql_type &&
	    (comparison_type == ExpressionType::COMPARE_DISTINCT_FROM ||
	     comparison_type == ExpressionType::COMPARE_NOT_DISTINCT_FROM)) {
		input_type = LogicalType::VARCHAR;
	}
	// add casts (if necessary)
	left =
	    BoundCastExpression::AddCastToType(binder, std::move(left), input_type, input_type.id() == LogicalTypeId::ENUM);
	right = BoundCastExpression::AddCastToType(binder, std::move(right), input_type,
	                                           input_type.id() == LogicalTypeId::ENUM);

	const auto collation_type = ComparisonCollationType(comparison_type);
	PushCollation(context, left, input_type, collation_type);
	PushCollation(context, right, input_type, collation_type);
	return true;
}

namespace {

bool ComparesAsRow(ClientContext &context, const Expression &expr) {
	return expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
	       expr.Cast<BoundFunctionExpression>().Function().GetName() == "row" &&
	       Catalog::DefaultCompatibility(context) == SqlCompatibility::POSTGRES;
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

std::unique_ptr<Expression> CreateRowComparison(ExpressionBinder &binder, ExpressionType type,
                                           std::vector<std::unique_ptr<Expression>> &left, std::vector<std::unique_ptr<Expression>> &right,
                                           ErrorData &error) {
	if (left.size() != right.size()) {
		error = ErrorData(ExceptionType::BINDER, "unequal number of entries in row expressions");
		return nullptr;
	}
	if (left.empty()) {
		error = ErrorData(ExceptionType::BINDER, "cannot compare rows of zero length");
		return nullptr;
	}
	for (idx_t i = 0; i < left.size(); i++) {
		if (!binder.PrepareComparison(type, left[i], right[i], error)) {
			return nullptr;
		}
	}
	return RowComparison::Create(type, std::move(left), std::move(right));
}

} // namespace

//! Unify the types of two bound operands and build the bound comparison over them. Returns nullptr and
//! sets the error if the two types cannot be compared.
std::unique_ptr<Expression> ExpressionBinder::CreateBoundComparison(ExpressionType comparison_type,
                                                               std::unique_ptr<Expression> left,
                                                               std::unique_ptr<Expression> right, ErrorData &error) {
	if (IsRowComparison(comparison_type) && ComparesAsRow(context, *left) && ComparesAsRow(context, *right)) {
		return CreateRowComparison(*this, comparison_type, left->Cast<BoundFunctionExpression>().GetChildrenMutable(),
		                           right->Cast<BoundFunctionExpression>().GetChildrenMutable(), error);
	}
	if (!PrepareComparison(comparison_type, left, right, error)) {
		return nullptr;
	}
	// now create the bound comparison expression
	return BoundComparisonExpression::Create(comparison_type, std::move(left), std::move(right));
}

BindResult ExpressionBinder::BindExpression(ComparisonExpression &expr, idx_t depth) {
	// first try to bind the children of the case expression
	ErrorData error;
	auto left = BindChild(expr.LeftMutable(), depth, error);
	auto right = BindChild(expr.RightMutable(), depth, error);
	if (error.HasError()) {
		return BindResult(std::move(error));
	}

	ErrorData compare_error;
	auto result = CreateBoundComparison(expr.GetExpressionType(), std::move(left), std::move(right), compare_error);
	if (!result) {
		compare_error.AddQueryLocation(expr);
		return BindResult(std::move(compare_error));
	}
	return BindResult(std::move(result));
}

} // namespace duckdb
