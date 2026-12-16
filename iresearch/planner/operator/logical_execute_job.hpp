#pragma once

#include "iresearch/planner/logical_operator.hpp"

namespace duckdb {

class CatalogEntry;

class LogicalExecuteJob : public LogicalOperator {
public:
	static constexpr const LogicalOperatorType TYPE = LogicalOperatorType::LOGICAL_EXECUTE_JOB;

public:
	explicit LogicalExecuteJob(CatalogEntry &job) : LogicalOperator(TYPE), job(job) {
	}

	CatalogEntry &job;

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
