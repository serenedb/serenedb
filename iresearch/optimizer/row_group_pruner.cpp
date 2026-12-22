#include "iresearch/optimizer/row_group_pruner.hpp"

#include "iresearch/common/numeric_utils.hpp"
#include "iresearch/execution/operator/join/join_filter_pushdown.hpp"
#include "iresearch/optimizer/join_filter_pushdown_optimizer.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/planner/operator/logical_limit.hpp"
#include "iresearch/planner/operator/logical_order.hpp"
#include "iresearch/storage/table/row_group_reorderer.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"

namespace duckdb {

RowGroupPruner::RowGroupPruner(ClientContext &context_p) : context(context_p) {
}

static std::shared_ptr<const Expression> LimitNodeExpression(const BoundLimitNode &node) {
	if (node.Type() == LimitNodeType::EXPRESSION_VALUE) {
		return std::shared_ptr<const Expression>(node.GetValueExpression().Copy());
	}
	return std::shared_ptr<const Expression>(
	    std::make_unique<BoundConstantExpression>(Value::BIGINT(NumericCast<int64_t>(node.GetConstantValue()))));
}

std::unique_ptr<LogicalOperator> RowGroupPruner::Optimize(std::unique_ptr<LogicalOperator> op) {
	if (!TryOptimize(*op)) {
		for (auto &child : op->children) {
			child = Optimize(std::move(child));
		}
	}

	return op;
}

bool RowGroupPruner::TryOptimize(LogicalOperator &op) const {
	optional_idx row_limit;
	optional_idx row_offset;
	bool push_limit = true;

	if (op.type != LogicalOperatorType::LOGICAL_LIMIT) {
		return false;
	}

	auto &logical_limit = op.Cast<LogicalLimit>();
	GetLimitAndOffset(logical_limit, row_limit, row_offset);
	auto logical_order = FindLogicalOrder(logical_limit);
	if (!logical_order) {
		return false;
	}

	// Only reorder row groups if there are no additional limit operators since they could modify the order
	std::reference_wrapper<LogicalOperator> current_op = *logical_order;
	while (!current_op.get().children.empty()) {
		if (current_op.get().children.size() > 1) {
			return false;
		}

		const auto op_type = current_op.get().type;
		if (op_type == LogicalOperatorType::LOGICAL_LIMIT) {
			return false;
		}
		if (op_type == LogicalOperatorType::LOGICAL_FILTER ||
		    op_type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY ||
		    op_type == LogicalOperatorType::LOGICAL_WINDOW || op_type == LogicalOperatorType::LOGICAL_DISTINCT ||
		    op_type == LogicalOperatorType::LOGICAL_UNNEST || op_type == LogicalOperatorType::LOGICAL_SAMPLE) {
			row_limit.SetInvalid();
			row_offset.SetInvalid();
			push_limit = false;
		}
		current_op = *current_op.get().children[0];
	}

	ColumnIndex column_index;
	const auto &order_key = logical_order->orders[0].expression->Cast<BoundColumnRefExpression>();
	auto logical_get = FindOrderedScan(
	    JoinFilterPushdownOptimizer::GetPushdownFilterTargets(*logical_order->children[0], order_key.Binding(), true),
	    column_index);
	if (!logical_get) {
		return false;
	}
	StorageIndex storage_index;
	if (!logical_get->TryGetStorageIndex(column_index, storage_index)) {
		return false;
	}

	if (logical_get->table_filters.HasFilters()) {
		bool invalidate;
		if (logical_get->function.supports_pushdown_filter && logical_get->bind_data) {
			// Per-filter: keep the pushed limit only if EVERY filter is applied before it
			// (BeforeLimit, e.g. an INCLUDE column). AfterLimit (lookup source) applies after the
			// limit, and Reject becomes a Filter node above the scan -- both force us to drop it.
			invalidate = false;
			for (auto &entry : logical_get->table_filters) {
				const auto col_id = logical_get->GetColumnIndex(entry.GetIndex()).GetPrimaryIndex();
				const auto pushdown =
				    logical_get->function.supports_pushdown_filter(*logical_get->bind_data, col_id, entry.Filter());
				// BeforeLimit is applied before the limit; Drop is removed entirely (redundant with how the
				// scan enforces the limit, e.g. a top-k collector's own boundary) -- neither invalidates the
				// pushed limit. AfterLimit / Reject do.
				if (pushdown != TableFilterPushdown::BeforeLimit && pushdown != TableFilterPushdown::Drop) {
					invalidate = true;
					break;
				}
			}
		} else {
			// No per-filter callback: filters present + the function does not apply filters before the
			// limit -> only reorder row groups, do not push the limit.
			invalidate = true;
		}
		if (invalidate) {
			row_limit.SetInvalid();
			row_offset.SetInvalid();
			push_limit = false;
		}
	}

	// We can use the RowGroupReorderer!
	const auto single_order_key = logical_order->orders.size() == 1;
	const auto &primary_order = logical_order->orders[0];
	auto options = CreateRowGroupReordererOptions(row_limit, row_offset, primary_order, *logical_get, storage_index,
	                                              logical_limit, single_order_key, push_limit);
	if (!options) {
		return false;
	}
	logical_get->SetScanOrder(context, std::move(options));

	return true;
}

void RowGroupPruner::GetLimitAndOffset(const LogicalLimit &logical_limit, optional_idx &row_limit,
                                       optional_idx &row_offset) const {
	// UNSET = no LIMIT = unbounded; leave row_limit invalid.
	if (logical_limit.limit_val.Type() == LimitNodeType::CONSTANT_VALUE) {
		row_limit = logical_limit.limit_val.GetConstantValue();
	}

	if (logical_limit.offset_val.Type() == LimitNodeType::CONSTANT_VALUE) {
		row_offset = logical_limit.offset_val.GetConstantValue();
	} else if (logical_limit.offset_val.Type() == LimitNodeType::UNSET) {
		row_offset = 0;
	}
}

optional_ptr<LogicalOrder> RowGroupPruner::FindLogicalOrder(const LogicalLimit &logical_limit) const {
	std::reference_wrapper<LogicalOperator> current_op = *logical_limit.children[0];
	while (current_op.get().type == LogicalOperatorType::LOGICAL_PROJECTION) {
		current_op = *current_op.get().children[0];
	}

	if (current_op.get().type != LogicalOperatorType::LOGICAL_ORDER_BY) {
		return nullptr;
	}

	auto &logical_order = current_op.get().Cast<LogicalOrder>();
	auto order_column_type = logical_order.orders[0].expression->GetReturnType();
	if (!order_column_type.IsNumeric() && !order_column_type.IsTemporal() &&
	    order_column_type != LogicalType::VARCHAR) {
		return nullptr;
	}

	if (logical_order.orders[0].expression->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
		return nullptr;
	}

	return logical_order;
}

optional_ptr<LogicalGet> RowGroupPruner::FindOrderedScan(const std::vector<PushdownFilterTarget> &scans,
                                                         ColumnIndex &column_index) {
	if (scans.size() != 1) {
		return nullptr;
	}

	auto &pushed_column = scans[0].columns[0];
	if (!RuntimeFilterCastUtil::PreservesStorageOrdering(pushed_column)) {
		// Field extractions and casts that can fail cannot use the raw column's ordering statistics.
		return nullptr;
	}

	auto &logical_get = scans[0].get;
	if (!logical_get.function.set_scan_order) {
		return nullptr;
	}

	column_index = logical_get.GetColumnIndex(pushed_column.probe_column_index);
	return logical_get;
}

bool RowGroupPruner::OrderScan(ClientContext &context, LogicalOperator &child, const BoundColumnRefExpression &key,
                               OrderType order_type, OrderByNullType null_order) {
	const auto &type = key.GetReturnType();
	if (!type.IsNumeric() && !type.IsTemporal() && type != LogicalType::VARCHAR) {
		return false;
	}
	ColumnIndex column_index;
	auto logical_get =
	    FindOrderedScan(JoinFilterPushdownOptimizer::GetBoundFilterTargets(child, key.Binding(), true), column_index);
	StorageIndex storage_index;
	if (!logical_get || logical_get->row_group_order_options ||
	    !logical_get->TryGetStorageIndex(column_index, storage_index)) {
		return false;
	}
	const auto column_type = type == LogicalType::VARCHAR ? OrderByColumnType::STRING : OrderByColumnType::NUMERIC;
	const auto order_by = order_type == OrderType::ASCENDING ? OrderByStatistics::MIN : OrderByStatistics::MAX;
	logical_get->SetScanOrder(context, std::make_unique<RowGroupOrderOptions>(storage_index, order_by, order_type, null_order,
	                                                                   column_type, optional_idx(), 0, 0, false));
	return true;
}

std::vector<PartitionStatistics> RowGroupPruner::RowGroupsOf(ClientContext &context, LogicalOperator &child,
                                                             const BoundColumnRefExpression &key,
                                                             StorageIndex &storage_index) {
	const auto &type = key.GetReturnType();
	if (!type.IsNumeric() && !type.IsTemporal() && type != LogicalType::VARCHAR) {
		return {};
	}
	ColumnIndex column_index;
	auto logical_get =
	    FindOrderedScan(JoinFilterPushdownOptimizer::GetBoundFilterTargets(child, key.Binding(), true), column_index);
	if (!logical_get || !logical_get->function.get_partition_stats ||
	    !logical_get->TryGetStorageIndex(column_index, storage_index)) {
		return {};
	}
	GetPartitionStatsInput input(logical_get->function, logical_get->bind_data.get());
	input.row_groups = true;
	return logical_get->function.get_partition_stats(context, input);
}

bool RowGroupPruner::SkipsHalfOfScan(ClientContext &context, LogicalOperator &child,
                                     const BoundColumnRefExpression &key, const OrderType order_type,
                                     const double needed_part) {
	StorageIndex storage_index;
	const auto row_groups = RowGroupsOf(context, child, key, storage_index);
	std::vector<RowGroupReorderer::PartitionOrderStatistics> statistics;
	statistics.reserve(row_groups.size());
	idx_t rows = 0;
	for (auto &row_group : row_groups) {
		if (auto &access = row_group.partition_row_group) {
			statistics.push_back({access->GetColumnStatistics(storage_index), access->MinMaxIsExact(storage_index)});
		} else {
			statistics.emplace_back();
		}
		rows += row_group.count;
	}
	const auto needed_rows = LossyNumericCast<idx_t>(needed_part * static_cast<double>(rows));
	const auto order_by = order_type == OrderType::ASCENDING ? OrderByStatistics::MIN : OrderByStatistics::MAX;
	const auto column_type =
	    key.GetReturnType() == LogicalType::VARCHAR ? OrderByColumnType::STRING : OrderByColumnType::NUMERIC;
	const RowGroupOrderOptions options(storage_index, order_by, order_type, OrderByNullType::NULLS_LAST, column_type,
	                                   needed_rows);
	const auto count_of = [&](idx_t row_group) { return row_groups[row_group].count; };
	idx_t read = 0;
	for (const auto row_group : RowGroupReorderer::OrderPartitions(options, statistics, count_of)) {
		read += count_of(row_group);
	}
	return 2 * read < rows;
}

OrderType RowGroupPruner::GroupLimitEnd(ClientContext &context, LogicalOperator &child,
                                        const BoundColumnRefExpression &key) {
	struct End {
		RowGroupOrderKey key;
		idx_t reached = 0;

		void Note(const RowGroupOrderKey &candidate) {
			if (RowGroupOrderKeys::IsNull(candidate, OrderByNullType::NULLS_LAST)) {
				return;
			}
			if (reached == 0 || candidate < key) {
				key = candidate;
				reached = 1;
			} else if (candidate == key) {
				reached++;
			}
		}
	};
	End min;
	End max;
	StorageIndex storage_index;
	for (auto &partition : RowGroupsOf(context, child, key, storage_index)) {
		if (!partition.partition_row_group) {
			continue;
		}
		auto stats = partition.partition_row_group->GetColumnStatistics(storage_index);
		if (!stats) {
			continue;
		}
		min.Note(
		    RowGroupOrderKeys::Get(*stats, OrderByStatistics::MIN, OrderType::ASCENDING, OrderByNullType::NULLS_LAST));
		max.Note(
		    RowGroupOrderKeys::Get(*stats, OrderByStatistics::MAX, OrderType::DESCENDING, OrderByNullType::NULLS_LAST));
	}
	return max.reached < min.reached ? OrderType::DESCENDING : OrderType::ASCENDING;
}

std::unique_ptr<RowGroupOrderOptions>
RowGroupPruner::CreateRowGroupReordererOptions(const optional_idx row_limit, const optional_idx row_offset,
                                               const BoundOrderByNode &primary_order, const LogicalGet &logical_get,
                                               const StorageIndex &storage_index, LogicalLimit &logical_limit,
                                               const bool single_order_key, const bool push_limit) const {
	const auto &colref = primary_order.expression->Cast<BoundColumnRefExpression>();
	const auto column_type =
	    colref.GetReturnType() == LogicalType::VARCHAR ? OrderByColumnType::STRING : OrderByColumnType::NUMERIC;
	const auto order_type = primary_order.type;
	const auto null_order = primary_order.null_order;
	const auto order_by = order_type == OrderType::ASCENDING ? OrderByStatistics::MIN : OrderByStatistics::MAX;
	optional_idx combined_limit =
	    row_limit.IsValid() && row_offset.IsValid() ? row_limit.GetIndex() + row_offset.GetIndex() : optional_idx();

	if (row_offset.IsValid() && row_offset.GetIndex() > 0 && !logical_get.table_filters.HasFilters() &&
	    logical_get.function.get_partition_stats) {
		// Try to prune with offset
		GetPartitionStatsInput input(logical_get.function, logical_get.bind_data.get());
		input.row_groups = true;
		auto partition_stats = logical_get.function.get_partition_stats(context, input);

		if (!partition_stats.empty()) {
			auto offset_puning_result =
			    RowGroupReorderer::GetOffsetAfterPruning(order_by, order_type, null_order, storage_index,
			                                             row_offset.GetIndex(), single_order_key, partition_stats);
			if (offset_puning_result.pruned_row_group_count > 0 || offset_puning_result.leading_null_group_offset > 0) {
				// We can prune row groups and/or reduce the offset by consuming definite NULL-only groups
				if (!logical_limit.unpruned_offset.IsValid()) {
					logical_limit.unpruned_offset = row_offset;
				}
				logical_limit.offset_val =
				    BoundLimitNode::ConstantValue(NumericCast<int64_t>(offset_puning_result.offset_remainder));

				if (combined_limit.IsValid()) {
					combined_limit = row_limit.GetIndex() + offset_puning_result.offset_remainder;
				}

				return std::make_unique<RowGroupOrderOptions>(storage_index, order_by, order_type, null_order, column_type,
				                                       combined_limit, offset_puning_result.pruned_row_group_count,
				                                       offset_puning_result.leading_null_group_offset,
				                                       single_order_key);
			}
		}
	}
	// Only sort row groups by primary order column and prune with limit if set
	std::shared_ptr<const Expression> limit_expression;
	std::shared_ptr<const Expression> offset_expression;
	const auto &limit_val = logical_limit.limit_val;
	const auto &offset_val = logical_limit.offset_val;
	const auto is_value = [](const BoundLimitNode &node) {
		return node.Type() == LimitNodeType::CONSTANT_VALUE || node.Type() == LimitNodeType::EXPRESSION_VALUE;
	};
	if (push_limit && is_value(limit_val) && (is_value(offset_val) || offset_val.Type() == LimitNodeType::UNSET) &&
	    (limit_val.Type() == LimitNodeType::EXPRESSION_VALUE || offset_val.Type() == LimitNodeType::EXPRESSION_VALUE)) {
		limit_expression = LimitNodeExpression(limit_val);
		if (offset_val.Type() != LimitNodeType::UNSET) {
			offset_expression = LimitNodeExpression(offset_val);
		}
	}
	return std::make_unique<RowGroupOrderOptions>(storage_index, order_by, order_type, null_order, column_type, combined_limit,
	                                       NumericCast<uint64_t>(0), NumericCast<uint64_t>(0), single_order_key,
	                                       std::move(limit_expression), std::move(offset_expression));
}

} // namespace duckdb
