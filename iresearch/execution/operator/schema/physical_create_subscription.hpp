#pragma once

#include "iresearch/execution/physical_operator.hpp"
#include "iresearch/parser/parsed_data/create_subscription_info.hpp"

namespace duckdb {

class PhysicalCreateSubscription : public PhysicalOperator {
public:
	static constexpr const PhysicalOperatorType TYPE = PhysicalOperatorType::CREATE_SUBSCRIPTION;

public:
	PhysicalCreateSubscription(PhysicalPlan &physical_plan, std::unique_ptr<CreateSubscriptionInfo> info,
	                           idx_t estimated_cardinality)
	    : PhysicalOperator(physical_plan, PhysicalOperatorType::CREATE_SUBSCRIPTION, {LogicalType::BIGINT},
	                       estimated_cardinality),
	      info(std::move(info)) {
	}

	std::unique_ptr<CreateSubscriptionInfo> info;

public:
	SourceResultType GetDataInternal(ExecutionContext &context, DataChunk &chunk,
	                                 OperatorSourceInput &input) const override;

	bool IsSource() const override {
		return true;
	}
};

} // namespace duckdb
