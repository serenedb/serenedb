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

#include "iresearch/execution/physical_operator.hpp"

namespace duckdb {

class PhysicalHashAggregate;

//! PhysicalDelimJoin represents a join where either the LHS or RHS will be duplicate eliminated and pushed into a
//! PhysicalColumnDataScan in the other side. Implementations are PhysicalLeftDelimJoin and PhysicalRightDelimJoin
class PhysicalDelimJoin : public PhysicalOperator {
public:
	PhysicalDelimJoin(PhysicalPlan &physical_plan, PhysicalOperatorType type, std::vector<LogicalType> types,
	                  PhysicalOperator &original_join, PhysicalOperator &distinct,
	                  const std::vector<std::reference_wrapper<const PhysicalOperator>> &delim_scans, idx_t estimated_cardinality,
	                  optional_idx delim_idx);

	PhysicalOperator &join;
	PhysicalHashAggregate &distinct;
	std::vector<std::reference_wrapper<const PhysicalOperator>> delim_scans;

	optional_idx delim_idx;

public:
	std::vector<std::reference_wrapper<const PhysicalOperator>> GetChildren() const override;
	std::vector<std::reference_wrapper<const PhysicalOperator>> GetSources() const override;

	bool IsSink() const override {
		return true;
	}
	bool ParallelSink() const override {
		return true;
	}
	OrderPreservationType SourceOrder() const override {
		return OrderPreservationType::NO_ORDER;
	}
	bool SinkOrderDependent() const override {
		return false;
	}

	InsertionOrderPreservingMap<std::string> ParamsToString() const override;
};

} // namespace duckdb
