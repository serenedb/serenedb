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

#include "iresearch/planner/logical_operator.hpp"

namespace duckdb {

//! LogicalFilter represents a filter operation (e.g. WHERE or HAVING clause)
class LogicalFilter : public LogicalOperator {
public:
	LogicalPlanSQLExportResult ToSQL(LogicalPlanSQLExportContext &context,
	                                 const LogicalPlanVerificationPath &path) override;

	static constexpr const LogicalOperatorType TYPE = LogicalOperatorType::LOGICAL_FILTER;

public:
	explicit LogicalFilter(std::unique_ptr<Expression> expression);
	LogicalFilter();

	std::vector<ProjectionIndex> projection_map;

public:
	std::vector<ColumnBinding> GetColumnBindings() override;

	bool HasProjectionMap() const override {
		return !projection_map.empty();
	}

	void Serialize(Serializer &serializer) const override;
	std::unique_ptr<LogicalOperator> Copy() const final;

	bool SplitPredicates() {
		return SplitPredicates(expressions);
	}
	//! Splits up the predicates of the LogicalFilter into a set of predicates
	//! separated by AND Returns whether or not any splits were made
	static bool SplitPredicates(std::vector<std::unique_ptr<Expression>> &expressions);
	static std::unique_ptr<LogicalOperator> SelectColumns(std::unique_ptr<LogicalOperator> op,
	                                                      const std::vector<ColumnBinding> &columns);

protected:
	void ResolveTypes() override;
	optional_ptr<LogicalOperator> GetBindingChild() override;
	void DeriveColumnBindings(std::vector<ColumnBinding> &bindings) override;
};

} // namespace duckdb
