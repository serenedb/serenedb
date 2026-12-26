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

#include "iresearch/common/constants.hpp"
#include "iresearch/common/enums/joinref_type.hpp"
#include "iresearch/utils/containers/node_hash_set.hpp"
#include "iresearch/planner/joinside.hpp"
#include "iresearch/planner/operator/logical_join.hpp"
#include "iresearch/execution/operator/join/join_filter_pushdown.hpp"

namespace duckdb {

//! LogicalComparisonJoin represents a join that involves comparisons between the LHS and RHS
class LogicalComparisonJoin : public LogicalJoin {
public:
	static constexpr const LogicalOperatorType TYPE = LogicalOperatorType::LOGICAL_INVALID;

public:
	explicit LogicalComparisonJoin(JoinType type,
	                               LogicalOperatorType logical_type = LogicalOperatorType::LOGICAL_COMPARISON_JOIN);

	//! The conditions of the join
	std::vector<JoinCondition> conditions;
	//! Used for duplicate-eliminated MARK joins
	std::vector<LogicalType> mark_types;
	//! The set of columns that will be duplicate eliminated from the LHS and pushed into the RHS
	std::vector<std::unique_ptr<Expression>> duplicate_eliminated_columns;
	//! If this is a DelimJoin, whether it has been flipped to de-duplicating the RHS instead
	bool delim_flipped = false;
	//! (If join_type == MARK) can this comparison join be converted from a mark join to semi
	bool convert_mark_to_semi = true;
	//! Scans where we should push generated filters into (if any)
	std::unique_ptr<JoinFilterPushdownInfo> filter_pushdown;

public:
	InsertionOrderPreservingMap<std::string> ParamsToString() const override;

	void Serialize(Serializer &serializer) const override;
	std::unique_ptr<LogicalOperator> Copy() const final;

public:
	static std::unique_ptr<LogicalOperator> CreateJoin(ClientContext &context, JoinType type, JoinRefType ref_type,
	                                              std::unique_ptr<LogicalOperator> left_child,
	                                              std::unique_ptr<LogicalOperator> right_child,
	                                              std::unique_ptr<Expression> condition);
	static std::unique_ptr<LogicalOperator> CreateJoin(JoinType type, JoinRefType ref_type,
	                                              std::unique_ptr<LogicalOperator> left_child,
	                                              std::unique_ptr<LogicalOperator> right_child,
	                                              std::vector<JoinCondition> conditions);

	static void ExtractJoinConditions(ClientContext &context, JoinType type, JoinRefType ref_type,
	                                  std::unique_ptr<LogicalOperator> &left_child, std::unique_ptr<LogicalOperator> &right_child,
	                                  const irs::containers::NodeHashSet<TableIndex> &left_bindings,
	                                  const irs::containers::NodeHashSet<TableIndex> &right_bindings,
	                                  std::vector<std::unique_ptr<Expression>> &expressions, std::vector<JoinCondition> &conditions);
	static void ExtractJoinConditions(ClientContext &context, JoinType type, JoinRefType ref_type,
	                                  std::unique_ptr<LogicalOperator> &left_child, std::unique_ptr<LogicalOperator> &right_child,
	                                  std::vector<std::unique_ptr<Expression>> &expressions, std::vector<JoinCondition> &conditions);
	static void ExtractJoinConditions(ClientContext &context, JoinType type, JoinRefType ref_type,
	                                  std::unique_ptr<LogicalOperator> &left_child, std::unique_ptr<LogicalOperator> &right_child,
	                                  std::unique_ptr<Expression> condition, std::vector<JoinCondition> &conditions);

	bool HasEquality(idx_t &range_count) const;
	bool HasArbitraryConditions() const;
	bool TryGetMarkJoinGroupTypes(std::vector<LogicalType> &group_types) const;
};

} // namespace duckdb
