#include "iresearch/execution/operator/schema/physical_create_schema.hpp"
#include "iresearch/catalog/catalog.hpp"
#include "iresearch/common/exception.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Source
//===--------------------------------------------------------------------===//
SourceResultType PhysicalCreateSchema::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                       OperatorSourceInput &input) const {
	auto &catalog = Catalog::GetCatalog(context.client, info->SchemaCatalog());
	if (catalog.IsSystemCatalog()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE), ERR_MSG("Cannot create schema in system catalog"));
	}
	Catalog::NoticeSkippedCreate(context.client, *info, catalog.CreateSchema(context.client, *info), info->SchemaName());

	return SourceResultType::FINISHED;
}

} // namespace duckdb
