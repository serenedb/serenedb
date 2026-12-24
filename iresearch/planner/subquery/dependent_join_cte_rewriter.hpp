//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/subquery/dependent_join_cte_rewriter.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/optimizer/column_binding_replacer.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"

namespace duckdb {

class LogicalMaterializedCTE;

class DependentJoinCTERewriter {
public:
	static void Rewrite(Binder &binder, std::unique_ptr<LogicalOperator> &plan);

private:
	struct RewriteResult;
	explicit DependentJoinCTERewriter(Binder &binder);

	void Rewrite(std::unique_ptr<LogicalOperator> &plan);
	void ConvertFilteredMarks(std::unique_ptr<LogicalOperator> &plan,
	                          const irs::containers::FlatHashMap<TableIndex, idx_t> &marker_reads);
	RewriteResult RewriteDependentJoins(std::unique_ptr<LogicalOperator> &plan,
	                                    const std::unique_ptr<LogicalOperator> &rewrite_root,
	                                    bool null_rejecting_filter_above = false, bool preserve_evidence_side = false);
	RewriteResult MaterializeDomain(std::unique_ptr<LogicalOperator> &plan,
	                                const std::unique_ptr<LogicalOperator> &rewrite_root,
	                                bool null_rejecting_filter_above, bool preserve_evidence_side,
	                                bool preserve_nested_evidence_side,
	                                optional_ptr<LogicalMaterializedCTE> input_domain);

private:
	Binder &binder;
	bool eliminate_domains;
	std::vector<TableIndex> generated_dedup_cte_indexes;
	std::set<TableIndex> marker_indexes;
	std::set<TableIndex> preserve_marker_indexes;
	std::set<TableIndex> preserve_nested_marker_indexes;
};

} // namespace duckdb
