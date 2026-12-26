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

#pragma once

#include "iresearch/optimizer/column_binding_replacer.hpp"
#include "iresearch/optimizer/remove_unused_columns.hpp"
#include "iresearch/optimizer/optimizer.hpp"
#include "iresearch/common/enums/order_type.hpp"

namespace duckdb {
class ClientContext;

enum class TopNPayloadType { SINGLE_COLUMN, STRUCT_PACK };

struct TopNWindowEliminationParameters {
	//! Whether the sort is ASCENDING or DESCENDING
	OrderType order_type;
	//! The number of values in the LIMIT clause
	int64_t limit;
	//! How we fetch the payload columns
	TopNPayloadType payload_type;
	//! Whether to include row numbers
	bool include_row_number;
	//! Whether the val or arg column contains null values
	bool can_be_null = false;
	//! The number of semantic window partitions
	idx_t partition_count = 0;
	//! Whether operators below the window can produce the same base-table row ID more than once
	bool row_ids_may_have_duplicates = false;
};

class TopNWindowElimination : public BaseColumnPruner {
public:
	explicit TopNWindowElimination(ClientContext &context, Optimizer &optimizer,
	                               optional_ptr<column_binding_map_t<std::unique_ptr<BaseStatistics>>> stats_p);

	std::unique_ptr<LogicalOperator> Optimize(std::unique_ptr<LogicalOperator> op);

private:
	bool CanOptimize(LogicalOperator &op);
	std::unique_ptr<LogicalOperator> OptimizeInternal(std::unique_ptr<LogicalOperator> op, ColumnBindingReplacer &replacer);

	std::unique_ptr<LogicalOperator> CreateAggregateOperator(LogicalWindow &window, std::vector<std::unique_ptr<Expression>> args,
	                                                    const TopNWindowEliminationParameters &params) const;
	std::unique_ptr<LogicalOperator> TryCreateUnnestOperator(std::unique_ptr<LogicalOperator> op,
	                                                    const TopNWindowEliminationParameters &params) const;
	std::unique_ptr<LogicalOperator> CreateProjectionOperator(std::unique_ptr<LogicalOperator> op,
	                                                     const TopNWindowEliminationParameters &params,
	                                                     const std::map<idx_t, idx_t> &group_idxs) const;

	std::vector<std::unique_ptr<Expression>> GenerateAggregatePayload(const std::vector<ColumnBinding> &bindings,
	                                                        const LogicalWindow &window, std::map<idx_t, idx_t> &group_idxs);
	bool TraverseProjectionBindings(const std::vector<ColumnBinding> &old_bindings, std::reference_wrapper<LogicalOperator> &op,
	                                std::vector<ColumnBinding> &new_bindings);
	std::unique_ptr<Expression> CreateAggregateExpression(std::vector<std::unique_ptr<Expression>> aggregate_params, bool requires_arg,
	                                                 const TopNWindowEliminationParameters &params) const;
	std::unique_ptr<Expression> CreateRowNumberGenerator(std::unique_ptr<Expression> aggregate_column_ref) const;
	void AddStructExtractExprs(std::vector<std::unique_ptr<Expression>> &exprs, const LogicalType &struct_type,
	                           const std::unique_ptr<BoundColumnRefExpression> &aggregate_column_ref) const;
	std::unique_ptr<LogicalOperator>
	UpdateTopmostBindings(TableIndex window_idx, std::unique_ptr<LogicalOperator> op, const std::vector<LogicalType> &types,
	                      const std::map<idx_t, idx_t> &group_idxs, const std::vector<ColumnBinding> &topmost_bindings,
	                      std::vector<ColumnBinding> &new_bindings, ColumnBindingReplacer &replacer,
	                      const TopNWindowEliminationParameters &params);
	TopNWindowEliminationParameters ExtractOptimizerParameters(const LogicalWindow &window, const LogicalFilter &filter,
	                                                           const std::vector<ColumnBinding> &bindings,
	                                                           std::vector<std::unique_ptr<Expression>> &aggregate_payload);

	// Semi-join reduction methods
	std::unique_ptr<LogicalOperator> TryPrepareLateMaterialization(const LogicalWindow &window,
	                                                          std::vector<std::unique_ptr<Expression>> &args,
	                                                          TopNWindowEliminationParameters &params);
	std::unique_ptr<LogicalOperator> ConstructLHS(LogicalGet &rhs, std::vector<ProjectionIndex> &projections) const;
	std::unique_ptr<LogicalOperator> ConstructJoin(std::unique_ptr<LogicalOperator> lhs, std::unique_ptr<LogicalOperator> rhs,
	                                          idx_t aggregate_offset, const TopNWindowEliminationParameters &params);
	bool CanUseLateMaterialization(const LogicalWindow &window, std::vector<std::unique_ptr<Expression>> &args,
	                               std::vector<ProjectionIndex> &projections, std::vector<std::reference_wrapper<LogicalOperator>> &stack,
	                               TopNWindowEliminationParameters &params);
	bool ExtractSingleBinding(std::unique_ptr<Expression> *expr, ColumnBinding &binding,
	                          bool require_direct_column_ref = false);

private:
	ClientContext &context;
	Optimizer &optimizer;
	optional_ptr<column_binding_map_t<std::unique_ptr<BaseStatistics>>> stats;
};
} // namespace duckdb
