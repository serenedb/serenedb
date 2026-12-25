#pragma once

#include "iresearch/execution/physical_operator.hpp"

namespace duckdb {

class AttachedDatabase;

class PhysicalCheckpoint : public PhysicalOperator {
public:
	static constexpr const PhysicalOperatorType TYPE = PhysicalOperatorType::CHECKPOINT;

public:
	PhysicalCheckpoint(PhysicalPlan &physical_plan, AttachedDatabase &database, bool force,
	                   idx_t estimated_cardinality)
	    : PhysicalOperator(physical_plan, TYPE, {LogicalType::BOOLEAN}, estimated_cardinality), database(database),
	      force(force) {
	}

	AttachedDatabase &database;
	bool force;

public:
	SourceResultType GetDataInternal(ExecutionContext &context, DataChunk &chunk,
	                                 OperatorSourceInput &input) const override;

	bool IsSource() const override {
		return true;
	}
};

} // namespace duckdb
