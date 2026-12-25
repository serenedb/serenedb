#include "iresearch/execution/operator/helper/physical_vacuum.hpp"

#include "iresearch/catalog/catalog.hpp"
#include "iresearch/main/attached_database.hpp"
#include "iresearch/main/database_manager.hpp"

namespace duckdb {

PhysicalVacuum::PhysicalVacuum(PhysicalPlan &physical_plan, std::unique_ptr<VacuumInfo> info_p,
                               optional_ptr<Catalog> catalog_p, optional_ptr<CatalogEntry> target_p,
                               idx_t estimated_cardinality)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::VACUUM, {LogicalType::BOOLEAN}, estimated_cardinality),
      info(std::move(info_p)), catalog(catalog_p), target(target_p) {
}

SourceResultType PhysicalVacuum::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                 OperatorSourceInput &input) const {
	const auto &options = info->options;
	if (options.maintenance == VacuumMaintenance::NONE) {
		return SourceResultType::FINISHED;
	}
	if (options.scope != VacuumScope::ALL) {
		catalog.get_mutable()->Vacuum(context.client, options, target);
		return SourceResultType::FINISHED;
	}
	for (auto &database : DatabaseManager::Get(context.client).GetDatabases()) {
		database->GetCatalog().Vacuum(context.client, options, nullptr);
	}
	return SourceResultType::FINISHED;
}

} // namespace duckdb
