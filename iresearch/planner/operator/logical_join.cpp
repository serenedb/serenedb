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

#include "iresearch/planner/operator/logical_join.hpp"

#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/main/config.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

LogicalJoin::LogicalJoin(JoinType join_type, LogicalOperatorType logical_type)
    : LogicalOperator(logical_type), join_type(join_type) {
}

std::vector<ColumnBinding> LogicalJoin::GetColumnBindings() {
	return GetDerivedColumnBindings();
}

optional_ptr<LogicalOperator> LogicalJoin::GetBindingChild() {
	if (join_type == JoinType::RIGHT_SEMI || join_type == JoinType::RIGHT_ANTI) {
		return children[1].get();
	}
	return children[0].get();
}

void LogicalJoin::DeriveColumnBindings(std::vector<ColumnBinding> &bindings) {
	if (join_type == JoinType::RIGHT_SEMI || join_type == JoinType::RIGHT_ANTI) {
		if (!right_projection_map.empty()) {
			bindings = MapBindings(bindings, right_projection_map);
		}
		return;
	}
	if (!left_projection_map.empty()) {
		bindings = MapBindings(bindings, left_projection_map);
	}
	if (join_type == JoinType::SEMI || join_type == JoinType::ANTI) {
		// for SEMI and ANTI join we only project the left hand side
		return;
	}
	if (join_type == JoinType::MARK) {
		// for MARK join we project the left hand side plus the MARK column
		bindings.emplace_back(mark_index, ProjectionIndex(0));
		return;
	}
	// for other join types we project both the LHS and the RHS
	auto right_bindings = MapBindings(children[1]->GetColumnBindings(), right_projection_map);
	bindings.insert(bindings.end(), right_bindings.begin(), right_bindings.end());
}

std::vector<TableIndex> LogicalJoin::GetTableIndex() const {
	std::vector<TableIndex> result;
	if (join_type == JoinType::MARK) {
		result.emplace_back(mark_index);
	}
	return result;
}

std::string LogicalJoin::GetName() const {
#ifdef DEBUG
	if (RuntimeOptions::debug_print_bindings && join_type == JoinType::MARK) {
		return absl::StrCat(LogicalOperator::GetName(), " #", mark_index.index);
	}
#endif
	return LogicalOperator::GetName();
}

void LogicalJoin::ResolveTypes() {
	types = MapTypes(children[0]->types, left_projection_map);
	if (join_type == JoinType::SEMI || join_type == JoinType::ANTI) {
		// for SEMI and ANTI join we only project the left hand side
		return;
	}
	if (join_type == JoinType::MARK) {
		// for MARK join we project the left hand side, plus a BOOLEAN column indicating the MARK
		types.emplace_back(LogicalType::BOOLEAN);
		return;
	}
	// for any other join we project both sides
	auto right_types = MapTypes(children[1]->types, right_projection_map);
	if (join_type == JoinType::RIGHT_SEMI || join_type == JoinType::RIGHT_ANTI) {
		types = right_types;
		return;
	}
	types.insert(types.end(), right_types.begin(), right_types.end());
}

void LogicalJoin::GetTableReferences(LogicalOperator &op, irs::containers::NodeHashSet<TableIndex> &bindings) {
	auto column_bindings = op.GetColumnBindings();
	for (auto binding : column_bindings) {
		bindings.insert(binding.table_index);
	}
}

void LogicalJoin::GetExpressionBindings(const Expression &root_expr, irs::containers::NodeHashSet<TableIndex> &bindings) {
	ExpressionIterator::VisitExpression<BoundColumnRefExpression>(root_expr,
	                                                              [&](const BoundColumnRefExpression &colref) {
		                                                              D_ASSERT(colref.Depth() == 0);
		                                                              bindings.insert(colref.Binding().table_index);
	                                                              });
}

void LogicalJoin::MoveJoinState(LogicalJoin &source, LogicalJoin &target) {
	D_ASSERT(source.join_type == target.join_type);
	target.mark_index = source.mark_index;
	target.left_projection_map = std::move(source.left_projection_map);
	target.right_projection_map = std::move(source.right_projection_map);
	if (source.has_estimated_cardinality) {
		target.SetEstimatedCardinality(source.estimated_cardinality);
	}
}

} // namespace duckdb
