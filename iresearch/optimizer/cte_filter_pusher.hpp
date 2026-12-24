//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/cte_filter_pusher.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/common/table_index.hpp"
#include "iresearch/planner/column_binding.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"

namespace duckdb {

class LogicalFilter;
class LogicalOperator;
class LogicalCTERef;
class LogicalMaterializedCTE;
class Optimizer;

class CTEFilterPusher {
public:
	explicit CTEFilterPusher(Optimizer &optimizer);
	//! Push consumer predicates and eligible join-key restrictions into materialized CTEs.
	std::unique_ptr<LogicalOperator> Optimize(std::unique_ptr<LogicalOperator> op);
	//! Discard planner guarantees before transformations that do not preserve consumer identity.
	static void ClearDependencies(LogicalOperator &op);

private:
	struct Consumer {
		std::reference_wrapper<LogicalCTERef> ref;
		optional_ptr<std::unique_ptr<LogicalOperator>> filter;
		bool can_be_skipped;
	};

	bool FindWritingDefinitions(const LogicalOperator &op);
	void Visit(std::unique_ptr<LogicalOperator> &op, optional_ptr<std::unique_ptr<LogicalOperator>> filter);
	void Restrict(LogicalMaterializedCTE &cte, std::vector<Consumer> &consumers);
	static void RemoveEnforcedConjuncts(const LogicalFilter &cte_filter, const std::vector<ColumnBinding> &cte_bindings,
	                                    std::vector<Consumer> &consumers);

	Optimizer &optimizer;
	irs::containers::FlatHashSet<TableIndex> writing_ctes;
	irs::containers::FlatHashMap<TableIndex, std::vector<Consumer>> cte_consumers;
	bool has_cte = false;
	idx_t recursive_steps = 0;
};

} // namespace duckdb
