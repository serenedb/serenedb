#include "iresearch/storage/checkpoint/table_data_writer.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/storage/table/column_checkpoint_state.hpp"
#include "iresearch/common/serializer/binary_serializer.hpp"

namespace duckdb {

RowGroupWriter::RowGroupWriter(TableDataWriter &writer, TableCatalogEntry &table,
                               PartialBlockManager &partial_block_manager)
    : writer(writer), table(table), partial_block_manager(partial_block_manager) {
	for (auto &col : table.GetColumns().Physical()) {
		compression_types.push_back(col.CompressionType());
	}
}

DatabaseInstance &RowGroupWriter::GetDatabase() {
	return table.ParentCatalog().GetDatabase();
}

AttachedDatabase &RowGroupWriter::GetAttachedDatabase() {
	return table.ParentCatalog().GetAttached();
}

} // namespace duckdb
