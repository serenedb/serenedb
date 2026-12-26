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
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/logical_operator.hpp"

namespace duckdb {

//! Rewrites fully decorrelated DelimJoins into materialized CTEs.
class DelimJoinCTERewriter {
public:
	static void Rewrite(Binder &binder, std::unique_ptr<LogicalOperator> &plan);

private:
	explicit DelimJoinCTERewriter(Binder &binder);

	void Rewrite(std::unique_ptr<LogicalOperator> &plan);
	BindingReplacementGraph RewriteDelimJoinsToCTEs(std::unique_ptr<LogicalOperator> &plan, LogicalOperator &rewrite_root,
	                                                bool null_rejecting_filter_above = false,
	                                                bool preserve_evidence_side = false);
	BindingReplacementGraph MaterializeDelimJoinAsCTE(std::unique_ptr<LogicalOperator> &plan, LogicalOperator &rewrite_root,
	                                                  bool null_rejecting_filter_above, bool preserve_evidence_side,
	                                                  bool preserve_nested_evidence_side);

private:
	Binder &binder;
	bool cte_deliminator_enabled;
	std::vector<TableIndex> generated_dedup_cte_indexes;
	std::set<TableIndex> marker_indexes;
	std::set<TableIndex> preserve_marker_indexes;
	std::set<TableIndex> preserve_nested_marker_indexes;
};

} // namespace duckdb
