//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/topn_optimizer.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/constants.hpp"
#include "iresearch/common/enums/expression_type.hpp"
#include "iresearch/common/optional_idx.hpp"
#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/planner/column_binding.hpp"
#include "iresearch/planner/expression.hpp"
#include "iresearch/planner/filter/table_filter_functions.hpp"
#include "iresearch/planner/operator/logical_limit.hpp"

namespace duckdb {
class ClientContext;
class LogicalOperator;
class LogicalTopN;
class Optimizer;

class TopN {
public:
	explicit TopN(ClientContext &context);

	//! Optimize ORDER BY + LIMIT to TopN
	std::unique_ptr<LogicalOperator> Optimize(std::unique_ptr<LogicalOperator> op);
	//! Whether we can perform the optimization on this operator
	static bool CanOptimize(LogicalOperator &op, optional_ptr<ClientContext> context = nullptr);
	static std::shared_ptr<DynamicFilterData> PushDynamicFilterIntoScans(ClientContext &context, LogicalOperator &child,
	                                                                ColumnBinding binding, const LogicalType &type,
	                                                                bool nulls_first, ExpressionType comparison_type,
	                                                                optional_idx max_pipeline_breakers = optional_idx());

private:
	void PushdownDynamicFilters(LogicalTopN &op);
	void PushdownGroupLimitFilter(LogicalLimit &limit);
	bool PushdownGroupOrderBound(LogicalTopN &op);
	void ReserveGroupFilter(LogicalTopN &op);
	bool PushdownDistinctOrderBound(LogicalTopN &op, idx_t total);

private:
	ClientContext &context;
};

} // namespace duckdb
