#include "iresearch/execution/operator/helper/physical_vacuum.hpp"

#include "iresearch/catalog/catalog.hpp"
#include "iresearch/main/attached_database.hpp"
#include "iresearch/main/database_manager.hpp"

namespace duckdb {

PhysicalVacuum::PhysicalVacuum(PhysicalPlan &physical_plan, std::unique_ptr<VacuumInfo> info_p,
                               BoundVacuumMaintenance maintenance_p, idx_t estimated_cardinality)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::VACUUM, {LogicalType::BOOLEAN}, estimated_cardinality),
      info(std::move(info_p)), maintenance(maintenance_p) {
}

SourceResultType PhysicalVacuum::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                 OperatorSourceInput &input) const {
	if (maintenance.maintenance == VacuumMaintenance::NONE) {
		return SourceResultType::FINISHED;
	}
	if (maintenance.scope != VacuumScope::ALL) {
		maintenance.catalog.get_mutable()->Vacuum(context.client, maintenance);
		return SourceResultType::FINISHED;
	}
	for (auto &database : DatabaseManager::Get(context.client).GetDatabases()) {
		database->GetCatalog().Vacuum(context.client, maintenance);
	}
	return SourceResultType::FINISHED;
}

} // namespace duckdb
