#include "iresearch/optimizer/filter_pushdown.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/operator/logical_distinct.hpp"

namespace duckdb {

unique_ptr<LogicalOperator> FilterPushdown::PushdownDistinct(unique_ptr<LogicalOperator> op) {
	D_ASSERT(op->type == LogicalOperatorType::LOGICAL_DISTINCT);
	auto &distinct = op->Cast<LogicalDistinct>();
	if (!distinct.order_by) {
		const auto child_type = op->children[0]->type;
		const bool ends_set_operation =
		    child_type == LogicalOperatorType::LOGICAL_UNION || child_type == LogicalOperatorType::LOGICAL_INTERSECT;
		auto volatile_filters =
		    ExtractFilters([&](const Filter &f) { return !ends_set_operation && f.filter->IsVolatile(); });
		op->children[0] = Rewrite(std::move(op->children[0]));
		return AddLogicalFilter(std::move(op), std::move(volatile_filters));
	}
	// no pushdown through DISTINCT ON (yet?)
	return FinishPushdown(std::move(op));
}

} // namespace duckdb
