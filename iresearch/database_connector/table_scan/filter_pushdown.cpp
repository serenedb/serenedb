#include "iresearch/database_connector/table_scan/filter_pushdown.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/function/scalar/struct_utils.hpp"
#include "iresearch/planner/expression/bound_comparison_expression.hpp"
#include "iresearch/planner/expression/bound_conjunction_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression/bound_operator_expression.hpp"
#include "iresearch/planner/filter/expression_filter.hpp"
#include "iresearch/planner/filter/table_filter_functions.hpp"

#include "iresearch/database_connector/query/query_writer.hpp"

#include "iresearch/database_connector/table_scan/filter_util.hpp"
#include "iresearch/database_connector/table_scan/table_scan_exception.hpp"

namespace dbconnector {
namespace table_scan {

using namespace duckdb;

FilterPushdown::Config
FilterPushdown::CreateConfig(char identifier_quote, char constant_quote, query::QuoteEscapeStyle escape_style,
                             query::Dialect dialect, std::string_view blob_literal_prefix,
                             std::string_view blob_literal_suffix, std::string_view varchar_comparison_collation,
                             write_distinct_from_t write_distinct_from, get_constant_range_t get_constant_range,
                             write_constant_t write_constant) {
	Config res;
	res.identifier_config = query::QueryWriter::CreateConfig(identifier_quote, escape_style, {}, {}, dialect);
	res.constant_config = query::QueryWriter::CreateConfig(constant_quote, escape_style, blob_literal_prefix,
	                                                       blob_literal_suffix, dialect);
	res.varchar_comparison_collation = varchar_comparison_collation;
	res.write_distinct_from = write_distinct_from;
	res.get_constant_range = get_constant_range;
	res.write_constant = write_constant;
	return res;
}

static std::string_view GetComparizonOperator(ExpressionType type) {
	switch (type) {
	case ExpressionType::COMPARE_EQUAL:
		return "=";
	case ExpressionType::COMPARE_NOTEQUAL:
		return "!=";
	case ExpressionType::COMPARE_LESSTHAN:
		return "<";
	case ExpressionType::COMPARE_GREATERTHAN:
		return ">";
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		return "<=";
	case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
		return ">=";
	default:
		// unsupported comparison type
		return {};
	}
}

static bool IsDirectReference(const Expression &expr) {
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::BOUND_REF:
	case ExpressionClass::BOUND_COLUMN_REF:
		return true;
	default:
		return false;
	}
}

static bool IsTypeSupported(const Value &value) {
	// all ordinary non-composite types
	switch (value.type().id()) {
	case LogicalTypeId::SQLNULL:
	case LogicalTypeId::BOOLEAN:
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::DATE:
	case LogicalTypeId::TIME:
	case LogicalTypeId::TIMESTAMP_SEC:
	case LogicalTypeId::TIMESTAMP_MS:
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_NS:
	case LogicalTypeId::DECIMAL:
	case LogicalTypeId::FLOAT:
	case LogicalTypeId::DOUBLE:
	case LogicalTypeId::CHAR:
	case LogicalTypeId::VARCHAR:
	case LogicalTypeId::BLOB:
	case LogicalTypeId::INTERVAL:
	case LogicalTypeId::UTINYINT:
	case LogicalTypeId::USMALLINT:
	case LogicalTypeId::UINTEGER:
	case LogicalTypeId::UBIGINT:
	case LogicalTypeId::TIMESTAMP_TZ:
	case LogicalTypeId::TIMESTAMP_TZ_NS:
	case LogicalTypeId::TIME_TZ:
	case LogicalTypeId::TIME_NS:
	case LogicalTypeId::BIT:
	case LogicalTypeId::STRING_LITERAL:
	case LogicalTypeId::INTEGER_LITERAL:
	case LogicalTypeId::BIGNUM:
	case LogicalTypeId::UHUGEINT:
	case LogicalTypeId::HUGEINT:
	case LogicalTypeId::POINTER:
	case LogicalTypeId::VALIDITY:
	case LogicalTypeId::UUID:
		return true;
	default:
		return false;
	}
}

static std::string WriteIsNull(std::string_view column_name, const BoundOperatorExpression &op) {
	if (op.GetChildren().size() == 1 && IsDirectReference(*op.GetChildren()[0])) {
		return absl::StrCat(column_name, " IS NULL");
	}
	return {};
}

static std::string WriteIsNotNull(std::string_view column_name, const BoundOperatorExpression &op) {
	if (op.GetChildren().size() == 1 && IsDirectReference(*op.GetChildren()[0])) {
		return absl::StrCat(column_name, " IS NOT NULL");
	}
	return {};
}

//! Serialize a comparison against a constant that compares above / below every value the column
//! can contain - the comparison is always true (for non-NULL values) or always false
static std::string WriteNonFiniteComparison(std::string_view column_name, ExpressionType comparison_type,
                                       dbconnector::table_scan::FilterConstantRange range) {
	using dbconnector::table_scan::FilterConstantRange;

	bool always_true;
	switch (comparison_type) {
	case ExpressionType::COMPARE_LESSTHAN:
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		always_true = range == FilterConstantRange::ABOVE_ALL_VALUES;
		break;
	case ExpressionType::COMPARE_GREATERTHAN:
	case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
		always_true = range == FilterConstantRange::BELOW_ALL_VALUES;
		break;
	case ExpressionType::COMPARE_NOTEQUAL:
		always_true = true;
		break;
	case ExpressionType::COMPARE_EQUAL:
		always_true = false;
		break;
	default:
		return {};
	}
	// note: a NULL value compares as NULL and is filtered out either way, matching IS NOT NULL
	return always_true ? absl::StrCat(column_name, " IS NOT NULL") : "FALSE";
}

static std::string WriteConstant(const FilterPushdown::Config &config, const Value &constant) {
	return config.write_constant ? config.write_constant(constant)
	                             : query::QueryWriter::WriteConstant(config.constant_config, constant);
}

static bool Collates(const FilterPushdown::Config &config, const Value &constant) {
	return constant.type().id() == LogicalTypeId::VARCHAR && !config.varchar_comparison_collation.empty();
}

static std::string WriteCollated(const FilterPushdown::Config &config, std::string_view constant_string) {
	return absl::StrCat(constant_string, " COLLATE ",
	                    query::QueryWriter::WriteQuotedAndEscaped(config.identifier_config,
	                                                              config.varchar_comparison_collation));
}

static std::string WriteComparison(const FilterPushdown::Config &config, std::string_view column_name,
                              ExpressionType comparison_type, const Value &constant) {
	if (!config.column_compares) {
		return {};
	}
	if (config.get_constant_range) {
		auto range = config.get_constant_range(constant);
		if (range != FilterConstantRange::FINITE) {
			return WriteNonFiniteComparison(column_name, comparison_type, range);
		}
	}
	const auto constant_string = WriteConstant(config, constant);
	const bool collates = Collates(config, constant);
	const auto collated = collates ? WriteCollated(config, constant_string) : std::string();
	const auto &compared = collates ? collated : constant_string;
	if ((comparison_type == ExpressionType::COMPARE_DISTINCT_FROM ||
	     comparison_type == ExpressionType::COMPARE_NOT_DISTINCT_FROM) &&
	    config.write_distinct_from) {
		return config.write_distinct_from(comparison_type, column_name, compared);
	}
	const auto operator_string = GetComparizonOperator(comparison_type);
	if (operator_string.empty()) {
		return {};
	}
	if (collates && comparison_type == ExpressionType::COMPARE_EQUAL) {
		return absl::StrCat("(", column_name, " = ", constant_string, " AND ", column_name, " ", operator_string, " ",
		                    compared, ")");
	}
	return absl::StrCat(column_name, " ", operator_string, " ", compared);
}

static std::string WriteConjunction(const FilterPushdown::Config &config, std::string_view column_name,
                               const std::vector<std::unique_ptr<Expression>> &filters, std::string_view op) {
	const bool is_or = op == "OR";
	std::string result;
	for (auto &filter : filters) {
		auto new_filter = FilterPushdown::TransformFilterExpression(config, column_name, *filter);
		if (new_filter.empty()) {
			// An optional (advisory) filter wrapper may be dropped from an AND: it
			// widens the SQL, never the result (the real predicate is enforced above
			// the scan). Dropping anything from an OR narrows the result, and dropping
			// a real AND conjunct widens the SQL past the filter -- both make the SQL
			// lie, so the whole filter renders empty and stays local.
			if (!is_or && ExpressionFilter::IsRootOptionalExpression(*filter)) {
				continue;
			}
			return {};
		}
		if (result.empty()) {
			absl::StrAppend(&result, "(", new_filter);
		} else {
			absl::StrAppend(&result, " ", op, " ", new_filter);
		}
	}
	if (result.empty()) {
		return {};
	}
	result += ")";
	return result;
}

static std::string WriteCompareIn(const FilterPushdown::Config &config, std::string_view column_name,
                             const BoundOperatorExpression &op) {
	if (!config.column_compares || op.GetChildren().empty() || !IsDirectReference(*op.GetChildren()[0])) {
		return {};
	}
	const auto quoted_collation =
	    config.varchar_comparison_collation.empty()
	        ? std::string()
	        : query::QueryWriter::WriteQuotedAndEscaped(config.identifier_config, config.varchar_comparison_collation);
	std::string in_list;
	std::string collated_list;
	bool collates = false;
	for (idx_t i = 1; i < op.GetChildren().size(); i++) {
		if (op.GetChildren()[i]->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
			return {};
		}
		auto &constant = op.GetChildren()[i]->Cast<BoundConstantExpression>().GetValue();
		if (!IsTypeSupported(constant)) {
			return {};
		}
		if (config.get_constant_range && config.get_constant_range(constant) != FilterConstantRange::FINITE) {
			// the column can never contain a non-finite value - drop the element
			continue;
		}
		const std::string_view separator = in_list.empty() ? "" : ", ";
		const auto constant_string = WriteConstant(config, constant);
		collates = Collates(config, constant);
		absl::StrAppend(&in_list, separator, constant_string);
		if (collates) {
			absl::StrAppend(&collated_list, separator, constant_string, " COLLATE ", quoted_collation);
		} else {
			absl::StrAppend(&collated_list, separator, constant_string);
		}
	}
	if (in_list.empty()) {
		// all elements were non-finite - the filter matches no rows
		return "FALSE";
	}
	if (!collates) {
		return absl::StrCat(column_name, " IN (", in_list, ")");
	}
	return absl::StrCat("(", column_name, " IN (", in_list, ") AND ", column_name, " IN (", collated_list, "))");
}

static std::string TransformExpressionSubject(const FilterPushdown::Config &config, std::string_view column_name,
                                         const Expression &expr) {
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::BOUND_REF:
	case ExpressionClass::BOUND_COLUMN_REF:
		return std::string(column_name);
	case ExpressionClass::BOUND_FUNCTION: {
		auto &func = expr.Cast<BoundFunctionExpression>();
		idx_t child_idx;
		if (!TryGetStructExtractChildIndex(func, child_idx) || func.GetChildren().empty()) {
			return {};
		}
		auto parent_name = TransformExpressionSubject(config, column_name, *func.GetChildren()[0]);
		if (parent_name.empty()) {
			return {};
		}
		auto &struct_type = func.GetChildren()[0]->GetReturnType();
		if (struct_type.id() != LogicalTypeId::STRUCT || StructType::IsUnnamed(struct_type)) {
			return {};
		}
		const auto &field = StructType::GetChildName(struct_type, child_idx).GetIdentifierName();
		auto &identifier_config = config.identifier_config;
		if (identifier_config.dialect == query::Dialect::ClickHouse) {
			// ClickHouse addresses a Tuple field as tupleElement(col, 'name').
			auto constant_config = query::QueryWriter::CreateConfig('\'', identifier_config.escape_style);
			return absl::StrCat("tupleElement(", parent_name, ", ",
			                    query::QueryWriter::WriteQuotedAndEscaped(constant_config, field), ")");
		}
		return absl::StrCat("(", parent_name, ").",
		                    query::QueryWriter::WriteQuotedAndEscaped(identifier_config, field));
	}
	default:
		return {};
	}
}

std::string FilterPushdown::TransformFilterExpression(const FilterPushdown::Config &config, std::string_view column_name,
                                                 const Expression &expr) {
	if (BoundComparisonExpression::IsComparison(expr)) {
		auto &comparison = expr.Cast<BoundFunctionExpression>();
		auto comparison_type = comparison.GetExpressionType();
		auto &left = BoundComparisonExpression::Left(comparison);
		auto &right = BoundComparisonExpression::Right(comparison);
		auto subject = TransformExpressionSubject(config, column_name, left);
		const Value *constant = nullptr;
		if (!subject.empty() && right.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
			constant = &right.Cast<BoundConstantExpression>().GetValue();
		} else {
			subject = TransformExpressionSubject(config, column_name, right);
			if (!subject.empty() && left.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
				constant = &left.Cast<BoundConstantExpression>().GetValue();
				comparison_type = FlipComparisonExpression(comparison_type);
			}
		}
		if (!constant || subject.empty() || !IsTypeSupported(*constant)) {
			return {};
		}
		return WriteComparison(config, subject, comparison_type, *constant);
	}

	switch (expr.GetExpressionClass()) {
	case ExpressionClass::BOUND_CONJUNCTION: {
		auto &conjunction = expr.Cast<BoundConjunctionExpression>();
		switch (conjunction.GetExpressionType()) {
		case ExpressionType::CONJUNCTION_AND:
			return WriteConjunction(config, column_name, conjunction.GetChildren(), "AND");
		case ExpressionType::CONJUNCTION_OR:
			return WriteConjunction(config, column_name, conjunction.GetChildren(), "OR");
		default:
			return {};
		}
	}
	case ExpressionClass::BOUND_OPERATOR: {
		auto &op = expr.Cast<BoundOperatorExpression>();
		if (op.GetChildren().empty()) {
			return {};
		}
		auto subject = TransformExpressionSubject(config, column_name, *op.GetChildren()[0]);
		if (subject.empty()) {
			return {};
		}
		switch (op.GetExpressionType()) {
		case ExpressionType::OPERATOR_IS_NULL:
			return WriteIsNull(subject, op);
		case ExpressionType::OPERATOR_IS_NOT_NULL:
			return WriteIsNotNull(subject, op);
		case ExpressionType::COMPARE_IN:
			return WriteCompareIn(config, subject, op);
		default:
			return {};
		}
	}
	case ExpressionClass::BOUND_FUNCTION: {
		auto &func = expr.Cast<BoundFunctionExpression>();
		if (func.Function().GetName() == OptionalFilterScalarFun::NAME && func.BindInfo()) {
			auto &data = func.BindInfo()->Cast<OptionalFilterFunctionData>();
			return data.child_filter_expr ? TransformFilterExpression(config, column_name, *data.child_filter_expr)
			                              : std::string();
		}
		if (func.Function().GetName() == SelectivityOptionalFilterScalarFun::NAME && func.BindInfo()) {
			auto &data = func.BindInfo()->Cast<SelectivityOptionalFilterFunctionData>();
			return data.child_filter_expr ? TransformFilterExpression(config, column_name, *data.child_filter_expr)
			                              : std::string();
		}
		return {};
	}
	default:
		return {};
	}
}

std::string FilterPushdown::TransformFilter(const FilterPushdown::Config &config, std::string_view column_name,
                                       const TableFilter &filter, column_t column_id) {
	if (IsVirtualColumn(column_id)) {
		// A rowid has no remote SQL identity; rendering anything (the old FALSE)
		// makes the SQL narrower than the filter. Unrenderable -> stays local.
		return {};
	}
	std::string column_name_quoted = query::QueryWriter::WriteQuotedAndEscaped(config.identifier_config, column_name);
	auto &expr = FilterUtil::GetExpression(filter, "FilterPushdown::TransformFilter");
	return TransformFilterExpression(config, column_name_quoted, expr);
}

} // namespace table_scan
} // namespace dbconnector
