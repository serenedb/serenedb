//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/operator/helper/physical_vacuum.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/utils/memory/optional_ptr.hpp"
#include "server/execution/operator.hpp"
#include "server/parser/parsed_data/vacuum_info.hpp"

namespace duckdb {
class Catalog;
class CatalogEntry;

//! PhysicalVacuum represents a VACUUM operation (i.e. VACUUM or ANALYZE)
class PhysicalVacuum : public PhysicalOperator {
public:
	static constexpr const PhysicalOperatorType TYPE = PhysicalOperatorType::VACUUM;

public:
	PhysicalVacuum(PhysicalPlan &physical_plan, std::unique_ptr<VacuumInfo> info, optional_ptr<Catalog> catalog,
	               optional_ptr<CatalogEntry> target, idx_t estimated_cardinality);

	std::unique_ptr<VacuumInfo> info;
	optional_ptr<Catalog> catalog;
	optional_ptr<CatalogEntry> target;

public:
	// Source interface
	SourceResultType GetDataInternal(ExecutionContext &context, DataChunk &chunk,
	                                 OperatorSourceInput &input) const override;

	bool IsSource() const override {
		return true;
	}
};

} // namespace duckdb
