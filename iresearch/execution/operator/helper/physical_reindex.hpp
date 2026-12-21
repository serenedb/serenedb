#pragma once

#include "iresearch/execution/physical_operator.hpp"
#include "iresearch/parser/qualified_name.hpp"

namespace duckdb {

class Catalog;

class PhysicalReindex : public PhysicalOperator {
public:
	static constexpr const PhysicalOperatorType TYPE = PhysicalOperatorType::REINDEX;

public:
	PhysicalReindex(PhysicalPlan &physical_plan, Catalog &catalog, QualifiedName index, idx_t estimated_cardinality)
	    : PhysicalOperator(physical_plan, TYPE, {LogicalType::BOOLEAN}, estimated_cardinality), catalog(catalog),
	      index(std::move(index)) {
	}

	Catalog &catalog;
	QualifiedName index;

public:
	SourceResultType GetDataInternal(ExecutionContext &context, DataChunk &chunk,
	                                 OperatorSourceInput &input) const override;

	bool IsSource() const override {
		return true;
	}
};

} // namespace duckdb
