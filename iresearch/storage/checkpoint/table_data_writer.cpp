#include "iresearch/storage/checkpoint/table_data_writer.hpp"

#include "iresearch/catalog/catalog_entry/duck_table_entry.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/storage/table/data_table_info.hpp"
#include "iresearch/storage/data_table.hpp"

namespace duckdb {

TableDataWriter::TableDataWriter(TableCatalogEntry &table_p, QueryContext context)
    : table(table_p.Cast<DuckTableEntry>()), context(context.GetClientContext()) {
	D_ASSERT(table_p.IsDuckTable());

	auto storage_compatibility = StorageCompatibility::FromDatabase(table_p.ParentCatalog().GetAttached());
	if (storage_compatibility.storage_version < StorageVersion::V1_4_4) {
		// older storage versions require legacy start row to be written
		require_legacy_start_row = true;
	}
	can_persist_rowid_gaps = storage_compatibility.CanPersistRowIdGaps();
}

TableDataWriter::~TableDataWriter() {
}

void TableDataWriter::WriteTableData(Serializer &metadata_serializer) {
	// start scanning the table and append the data to the uncompressed segments
	table.GetStorage().Checkpoint(*this, metadata_serializer);
}

void TableDataWriter::AddRowGroup(RowGroupPointer &&row_group_pointer, unique_ptr<RowGroupWriter> writer) {
	row_group_pointers.push_back(std::move(row_group_pointer));
}

AttachedDatabase &TableDataWriter::GetAttached() {
	return table.ParentCatalog().GetAttached();
}

DatabaseInstance &TableDataWriter::GetDatabase() {
	return table.ParentCatalog().GetDatabase();
}

unique_ptr<TaskExecutor> TableDataWriter::CreateTaskExecutor() {
	if (context) {
		return make_uniq<TaskExecutor>(*context);
	}
	return make_uniq<TaskExecutor>(TaskScheduler::GetScheduler(GetDatabase()));
}

optional_ptr<ClientContext> TableDataWriter::TryGetClientContext() const {
	return context;
}

} // namespace duckdb
