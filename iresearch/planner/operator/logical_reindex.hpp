#pragma once

#include "iresearch/parser/qualified_name.hpp"
#include "iresearch/planner/logical_operator.hpp"

namespace duckdb {

class Catalog;

class LogicalReindex : public LogicalOperator {
public:
	static constexpr const LogicalOperatorType TYPE = LogicalOperatorType::LOGICAL_REINDEX;

public:
	LogicalReindex(Catalog &catalog, QualifiedName index)
	    : LogicalOperator(TYPE), catalog(catalog), index(std::move(index)) {
	}

	Catalog &catalog;
	QualifiedName index;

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
