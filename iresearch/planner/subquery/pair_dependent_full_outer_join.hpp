//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/subquery/pair_dependent_full_outer_join.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/utils/containers/node_hash_set.hpp"
#include "iresearch/optimizer/column_binding_replacer.hpp"

namespace duckdb {

class Binder;

struct PairDependentJoinPlan {
	std::unique_ptr<LogicalOperator> plan;
	BindingReplacementGraph output_replacements;
};

//! Plans the match-domain rewrite for pair-dependent FULL OUTER JOIN predicates.
class PairDependentFullOuterJoinPlanner {
public:
	static PairDependentJoinPlan Plan(Binder &binder, std::unique_ptr<Expression> condition,
	                                  std::unique_ptr<LogicalOperator> left, std::unique_ptr<LogicalOperator> right,
	                                  const irs::containers::NodeHashSet<TableIndex> &left_bindings,
	                                  const irs::containers::NodeHashSet<TableIndex> &right_bindings);
};

} // namespace duckdb
