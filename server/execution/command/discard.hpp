#pragma once

#include "server/execution/operator.hpp"
#include "server/parser/statement/discard.hpp"

namespace duckdb {

class PhysicalDiscard : public PhysicalOperator {
public:
	static constexpr const PhysicalOperatorType TYPE = PhysicalOperatorType::DISCARD;

public:
	PhysicalDiscard(PhysicalPlan &physical_plan, DiscardTarget target, idx_t estimated_cardinality)
	    : PhysicalOperator(physical_plan, TYPE, {LogicalType::BOOLEAN}, estimated_cardinality), target(target) {
	}

	DiscardTarget target;

public:
	SourceResultType GetDataInternal(ExecutionContext &context, DataChunk &chunk,
	                                 OperatorSourceInput &input) const override;

	bool IsSource() const override {
		return true;
	}
};

} // namespace duckdb
