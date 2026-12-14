#include "iresearch/parser/result_modifier.hpp"
#include "iresearch/parser/expression_util.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

bool ResultModifier::Equals(const ResultModifier &other) const {
	return type == other.type;
}

bool LimitModifier::Equals(const ResultModifier &other_p) const {
	if (!ResultModifier::Equals(other_p)) {
		return false;
	}
	auto &other = other_p.Cast<LimitModifier>();
	if (limit_type != other.limit_type) {
		return false;
	}
	if (!ParsedExpression::Equals(limit, other.limit)) {
		return false;
	}
	if (!ParsedExpression::Equals(offset, other.offset)) {
		return false;
	}
	return true;
}

std::unique_ptr<ResultModifier> LimitModifier::Copy() const {
	auto copy = std::make_unique<LimitModifier>();
	copy->limit_type = limit_type;
	if (limit) {
		copy->limit = limit->Copy();
	}
	if (offset) {
		copy->offset = offset->Copy();
	}
	return std::move(copy);
}

bool DistinctModifier::Equals(const ResultModifier &other_p) const {
	if (!ResultModifier::Equals(other_p)) {
		return false;
	}
	auto &other = other_p.Cast<DistinctModifier>();
	if (!ExpressionUtil::ListEquals(distinct_on_targets, other.distinct_on_targets)) {
		return false;
	}
	return true;
}

std::unique_ptr<ResultModifier> DistinctModifier::Copy() const {
	auto copy = std::make_unique<DistinctModifier>();
	for (auto &expr : distinct_on_targets) {
		copy->distinct_on_targets.push_back(expr->Copy());
	}
	return std::move(copy);
}

bool OrderModifier::Equals(const ResultModifier &other_p) const {
	if (!ResultModifier::Equals(other_p)) {
		return false;
	}
	auto &other = other_p.Cast<OrderModifier>();
	if (orders.size() != other.orders.size()) {
		return false;
	}
	for (idx_t i = 0; i < orders.size(); i++) {
		if (orders[i].type != other.orders[i].type) {
			return false;
		}
		if (!BaseExpression::Equals(*orders[i].expression, *other.orders[i].expression)) {
			return false;
		}
	}
	return true;
}

bool OrderModifier::Equals(const std::unique_ptr<OrderModifier> &left, const std::unique_ptr<OrderModifier> &right) {
	if (left.get() == right.get()) {
		return true;
	}
	if (!left || !right) {
		return false;
	}
	return left->Equals(*right);
}

std::unique_ptr<ResultModifier> OrderModifier::Copy() const {
	auto copy = std::make_unique<OrderModifier>();
	for (auto &order : orders) {
		copy->orders.emplace_back(order.type, order.null_order, order.expression->Copy());
	}
	return std::move(copy);
}

std::string OrderByNode::ToString() const {
	const auto direction = [&]() -> std::string_view {
		switch (type) {
		case OrderType::ASCENDING:
			return " ASC";
		case OrderType::DESCENDING:
			return " DESC";
		default:
			return {};
		}
	}();
	const auto nulls = [&]() -> std::string_view {
		switch (null_order) {
		case OrderByNullType::NULLS_FIRST:
			return " NULLS FIRST";
		case OrderByNullType::NULLS_LAST:
			return " NULLS LAST";
		default:
			return {};
		}
	}();
	return absl::StrCat(expression->ToString(), direction, nulls);
}

} // namespace duckdb
