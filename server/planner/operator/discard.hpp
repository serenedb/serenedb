#pragma once

#include "iresearch/parser/statement/discard_statement.hpp"
#include "iresearch/planner/logical_operator.hpp"

namespace duckdb {

class LogicalDiscard : public LogicalOperator {
public:
	static constexpr const LogicalOperatorType TYPE = LogicalOperatorType::LOGICAL_DISCARD;

public:
	explicit LogicalDiscard(DiscardTarget target) : LogicalOperator(TYPE), target(target) {
	}

	DiscardTarget target;

public:
	idx_t EstimateCardinality(ClientContext &context) override {
		return 1;
	}
	bool SupportSerialization() const override {
		return false;
	}

protected:
	void ResolveTypes() override {
		types.emplace_back(LogicalType::BOOLEAN);
	}
};

} // namespace duckdb
