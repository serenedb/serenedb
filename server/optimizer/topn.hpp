//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/topn_optimizer.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/utils/constants.hpp"
#include "iresearch/types/expression_type.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "server/execution/join/filter_pushdown.hpp"
#include "server/planner/expression/expression.hpp"
#include "server/planner/filter/functions.hpp"
#include "server/planner/operator/limit.hpp"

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
	static std::shared_ptr<DynamicFilterData> PushDynamicFilterIntoScans(const std::vector<PushdownFilterTarget> &scans,
	                                                                const LogicalType &type, bool nulls_first,
	                                                                ExpressionType comparison_type);

private:
	void PushdownDynamicFilters(LogicalTopN &op);
	void PushdownGroupLimitFilter(LogicalLimit &limit);
	bool PushdownGroupOrderBound(LogicalTopN &op);
	bool PushdownDistinctOrderBound(LogicalTopN &op);

private:
	ClientContext &context;
};

} // namespace duckdb
