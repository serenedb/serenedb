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


#include "iresearch/planner/subquery/equal_outer_values.hpp"

#include "iresearch/common/type_visitor.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/column_binding_map.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_comparison_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression/bound_subquery_expression.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/planner/logical_operator_visitor.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>
#include <string_view>

namespace duckdb {

namespace {

enum class Results : uint8_t {
	IDENTICAL,
	EQUAL,
	DIFFERENT,
};

bool IsDivision(std::string_view name) {
	return name == "/" || name == "//";
}

bool KeepsEquality(std::string_view name) {
	static constexpr std::array<std::string_view, 13> FUNCTIONS = {
	    "+", "-", "*", "abs", "ceil", "ceiling", "floor", "round", "row", "sqrt", "struct_extract", "struct_extract_at", "trunc"};
	return IsDivision(name) || absl::c_linear_search(FUNCTIONS, name);
}

bool ShowsRepresentation(const LogicalType &type) {
	return TypeVisitor::Contains(type, [](const LogicalType &child) {
		return child.id() == LogicalTypeId::INTERVAL || child.id() == LogicalTypeId::VARIANT;
	});
}

bool HoldsFloats(const LogicalType &type) {
	return !BoundComparisonExpression::EqualityPreservesValueRepresentation(type) && !ShowsRepresentation(type);
}

class EqualOuterValues {
public:
	EqualOuterValues(ClientContext &context, const CorrelatedColumns &correlated)
	    : zero_divisor_fails(!Settings::Get<IeeeFloatingPointOpsSetting>(context)) {
		for (auto &column : correlated) {
			if (!BoundComparisonExpression::EqualityPreservesValueRepresentation(column.type)) {
				columns.insert(column.binding);
			}
		}
	}

	bool TellsApart(const LogicalOperator &plan, optional_ptr<const Expression> condition) {
		if (columns.empty()) {
			return false;
		}
		if (TellsApart(plan) || (reaches_columns && TellsApart(plan))) {
			return true;
		}
		return condition && Compare(*condition) == Results::DIFFERENT;
	}

private:
	bool TellsApart(const LogicalOperator &op) {
		const bool compares_values = op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
		                             op.type == LogicalOperatorType::LOGICAL_ASOF_JOIN ||
		                             op.type == LogicalOperatorType::LOGICAL_ORDER_BY;
		bool tells_apart = false;
		LogicalOperatorVisitor::EnumerateExpressions(op, [&](const std::unique_ptr<Expression> *expression) {
			const auto results = Compare(**expression);
			if (results == Results::EQUAL && !compares_values) {
				reaches_columns = true;
				tells_apart = tells_apart || ShowsRepresentation((*expression)->GetReturnType());
			}
			tells_apart = tells_apart || results == Results::DIFFERENT;
		});
		return tells_apart || absl::c_any_of(op.children, [&](const std::unique_ptr<LogicalOperator> &child) {
			       return child && TellsApart(*child);
		       });
	}

	Results Compare(const Expression &expr) {
		const auto results = CompareUntyped(expr);
		return results == Results::EQUAL &&
		               BoundComparisonExpression::EqualityPreservesValueRepresentation(expr.GetReturnType())
		           ? Results::IDENTICAL
		           : results;
	}

	Results CompareUntyped(const Expression &expr) {
		if (expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
			const bool may_differ = columns.contains(expr.Cast<BoundColumnRefExpression>().Binding()) ||
			                        (reaches_columns && HoldsFloats(expr.GetReturnType()));
			return may_differ ? Results::EQUAL : Results::IDENTICAL;
		}
		if (expr.GetExpressionClass() == ExpressionClass::BOUND_SUBQUERY) {
			auto &subquery = expr.Cast<BoundSubqueryExpression>();
			if (!subquery.Subquery().plan || TellsApart(*subquery.Subquery().plan)) {
				return Results::DIFFERENT;
			}
		}
		auto results = Results::IDENTICAL;
		bool only_floats = true;
		idx_t child_idx = 0;
		bool divides_by_equal = false;
		ExpressionIterator::EnumerateChildren(expr, [&](const Expression &child) {
			const auto child_results = Compare(child);
			results = std::max(results, child_results);
			only_floats = only_floats && (child_results == Results::IDENTICAL || HoldsFloats(child.GetReturnType()));
			divides_by_equal = divides_by_equal || (child_idx++ == 1 && child_results == Results::EQUAL);
		});
		if (results != Results::EQUAL) {
			return results;
		}
		switch (expr.GetExpressionClass()) {
		case ExpressionClass::BOUND_SUBQUERY:
		case ExpressionClass::BOUND_OPERATOR:
		case ExpressionClass::BOUND_CONJUNCTION:
		case ExpressionClass::BOUND_CASE:
		case ExpressionClass::BOUND_UNNEST:
			return Results::EQUAL;
		case ExpressionClass::BOUND_AGGREGATE:
		case ExpressionClass::BOUND_WINDOW:
			return only_floats ? Results::EQUAL : Results::DIFFERENT;
		case ExpressionClass::BOUND_FUNCTION:
			break;
		default:
			return Results::DIFFERENT;
		}
		if (BoundComparisonExpression::IsComparison(expr) || expr.GetExpressionType() == ExpressionType::COMPARE_BETWEEN) {
			return Results::IDENTICAL;
		}
		if (BoundCastExpression::IsCast(expr)) {
			return only_floats && expr.GetReturnType().IsNumeric() ? Results::EQUAL : Results::DIFFERENT;
		}
		const std::string_view name = expr.Cast<BoundFunctionExpression>().Function().GetName().GetIdentifierName();
		if (name == "normalized_interval" || name == "variant_comparator") {
			return Results::IDENTICAL;
		}
		if (!KeepsEquality(name) || (IsDivision(name) && divides_by_equal && !zero_divisor_fails)) {
			return Results::DIFFERENT;
		}
		return only_floats || name.starts_with("struct_extract") || name == "row" ? Results::EQUAL : Results::DIFFERENT;
	}

	const bool zero_divisor_fails;
	bool reaches_columns = false;
	column_binding_set_t columns;
};

} // namespace

bool TellsEqualValuesApart(ClientContext &context, const CorrelatedColumns &columns, const LogicalOperator &plan,
                           optional_ptr<const Expression> condition) {
	return EqualOuterValues(context, columns).TellsApart(plan, condition);
}

} // namespace duckdb
