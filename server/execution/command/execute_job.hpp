#pragma once

#include "iresearch/execution/physical_operator.hpp"

namespace duckdb {

class CatalogEntry;

class PhysicalExecuteJob : public PhysicalOperator {
public:
	static constexpr const PhysicalOperatorType TYPE = PhysicalOperatorType::EXECUTE_JOB;

public:
	PhysicalExecuteJob(PhysicalPlan &physical_plan, CatalogEntry &job, idx_t estimated_cardinality)
	    : PhysicalOperator(physical_plan, TYPE, {LogicalType::BOOLEAN}, estimated_cardinality), job(job) {
	}

	CatalogEntry &job;

public:
	SourceResultType GetDataInternal(ExecutionContext &context, DataChunk &chunk,
	                                 OperatorSourceInput &input) const override;

	bool IsSource() const override {
		return true;
	}
};

} // namespace duckdb
