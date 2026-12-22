#pragma once

#include "server/planner/operator/operator.hpp"

namespace duckdb {

class AttachedDatabase;

class LogicalCheckpoint : public LogicalOperator {
public:
	static constexpr const LogicalOperatorType TYPE = LogicalOperatorType::LOGICAL_CHECKPOINT;

public:
	LogicalCheckpoint(AttachedDatabase &database, bool force)
	    : LogicalOperator(TYPE), database(database), force(force) {
	}

	AttachedDatabase &database;
	bool force;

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
