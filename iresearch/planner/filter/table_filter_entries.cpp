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

#include <absl/synchronization/mutex.h>

#include <bit>
#include <span>

#include "iresearch/planner/expression/bound_comparison_expression.hpp"
#include "iresearch/planner/expression/bound_conjunction_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression/bound_operator_expression.hpp"
#include "iresearch/planner/filter/expression_filter.hpp"
#include "iresearch/planner/filter/table_filter_functions.hpp"
#include "iresearch/planner/table_filter_state.hpp"

namespace duckdb {

namespace {

constexpr uint64_t IN_LIST_PROBE_COST = 8;

struct EntryResolver {
	uint32_t entries;
	bool sorted;
	irs::EntryBound bound;

	uint32_t Lower(std::string_view key) const {
		return bound(key, false);
	}

	uint32_t Upper(std::string_view key) const {
		return bound(key, true);
	}

	irs::EntryRange EqualRange(std::string_view key) const {
		return {Lower(key), Upper(key)};
	}

	bool Resolve(const Expression &expr, irs::EntryRanges &out) const {
		switch (expr.GetExpressionClass()) {
		case ExpressionClass::BOUND_OPERATOR: {
			const auto &op = expr.Cast<BoundOperatorExpression>();
			const auto type = op.GetExpressionType();
			if (type == ExpressionType::COMPARE_IN) {
				return sorted && ResolveIn(op.GetChildren(), out);
			}
			if ((type != ExpressionType::OPERATOR_IS_NULL && type != ExpressionType::OPERATOR_IS_NOT_NULL) ||
			    !ExpressionFilter::IsSimpleFilterColumnRef(*op.GetChildren()[0])) {
				return false;
			}
			out = type == ExpressionType::OPERATOR_IS_NULL ? irs::EntryRanges {{0, 1}} : irs::Normalize({{1, entries}});
			return true;
		}
		case ExpressionClass::BOUND_FUNCTION:
			if (const auto data = ExpressionFilter::GetOptionalDynamicFilterData(expr)) {
				return sorted && ResolveDynamic(expr, *data, out);
			}
			if (const auto child = ExpressionFilter::GetOptionalFilterChild(expr)) {
				return Resolve(*child, out);
			}
			return sorted && ResolveComparison(expr.Cast<BoundFunctionExpression>(), out);
		case ExpressionClass::BOUND_CONJUNCTION:
			return ResolveConjunction(expr.Cast<BoundConjunctionExpression>(), out);
		default:
			return false;
		}
	}

	bool ResolveConjunction(const BoundConjunctionExpression &conjunction, irs::EntryRanges &out) const {
		const auto &children = conjunction.GetChildren();
		if (!Resolve(*children[0], out)) {
			return false;
		}
		irs::EntryRanges ranges;
		for (size_t i = 1; i < children.size(); ++i) {
			if (!Resolve(*children[i], ranges)) {
				return false;
			}
			if (conjunction.GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
				out = irs::Intersect(out, ranges);
			} else {
				out.insert(out.end(), ranges.begin(), ranges.end());
				out = irs::Normalize(std::move(out));
			}
		}
		return true;
	}

	bool ResolveIn(std::span<const std::unique_ptr<Expression>> children, irs::EntryRanges &out) const {
		const uint64_t n = entries;
		if (!ExpressionFilter::IsSimpleFilterColumnRef(*children[0]) ||
		    (children.size() - 1) * IN_LIST_PROBE_COST * std::bit_width(n) > n) {
			return false;
		}
		irs::EntryRanges ranges;
		for (const auto &child : children.subspan(1)) {
			if (child->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
				return false;
			}
			const auto &value = child->Cast<BoundConstantExpression>().GetValue();
			if (value.type().id() != LogicalTypeId::VARCHAR) {
				return false;
			}
			if (!value.IsNull()) {
				ranges.push_back(EqualRange(StringValue::Get(value)));
			}
		}
		out = irs::Normalize(std::move(ranges));
		return true;
	}

	bool ResolveComparison(const BoundFunctionExpression &function, irs::EntryRanges &out) const {
		auto comparison = function.GetExpressionType();
		if (!BoundComparisonExpression::IsComparison(comparison)) {
			return false;
		}
		const auto constant = ExpressionFilter::TryGetColumnConstantComparison(function, comparison);
		return constant && ResolveConstant(comparison, constant->GetValue(), out);
	}

	bool ResolveDynamic(const Expression &expr, DynamicFilterData &data, irs::EntryRanges &out) const {
		const auto &function = ExpressionFilter::GetOptionalFilterChild(expr)->Cast<BoundFunctionExpression>();
		if (!ExpressionFilter::IsSimpleFilterColumnRef(*function.GetChildren()[0])) {
			return false;
		}
		Value constant;
		{
			const absl::ReaderMutexLock guard(data.lock);
			if (data.version.load(std::memory_order_relaxed) == 0) {
				out = irs::Normalize({{0, entries}});
				return true;
			}
			constant = data.constant;
		}
		return ResolveConstant(data.comparison_type, constant, out);
	}

	bool ResolveConstant(ExpressionType comparison, const Value &value, irs::EntryRanges &out) const {
		if (value.type().id() != LogicalTypeId::VARCHAR) {
			return false;
		}
		switch (comparison) {
		case ExpressionType::COMPARE_EQUAL:
		case ExpressionType::COMPARE_NOTEQUAL:
		case ExpressionType::COMPARE_LESSTHAN:
		case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		case ExpressionType::COMPARE_GREATERTHAN:
		case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
			break;
		default:
			return false;
		}
		if (value.IsNull()) {
			out.clear();
			return true;
		}
		const std::string_view key = StringValue::Get(value);
		switch (comparison) {
		case ExpressionType::COMPARE_EQUAL:
			out = irs::Normalize({EqualRange(key)});
			break;
		case ExpressionType::COMPARE_NOTEQUAL: {
			const auto [lo, hi] = EqualRange(key);
			out = irs::Normalize({{1, lo}, {hi, entries}});
			break;
		}
		case ExpressionType::COMPARE_LESSTHAN:
			out = irs::Normalize({{1, Lower(key)}});
			break;
		case ExpressionType::COMPARE_LESSTHANOREQUALTO:
			out = irs::Normalize({{1, Upper(key)}});
			break;
		case ExpressionType::COMPARE_GREATERTHAN:
			out = irs::Normalize({{Upper(key), entries}});
			break;
		default:
			out = irs::Normalize({{Lower(key), entries}});
			break;
		}
		return true;
	}
};

} // namespace

bool ExpressionFilterState::ResolveEntries(uint32_t entries, bool sorted, irs::EntryBound bound,
                                           irs::EntryRanges &ranges) const {
	return EntryResolver {entries, sorted, bound}.Resolve(expression, ranges);
}

} // namespace duckdb
