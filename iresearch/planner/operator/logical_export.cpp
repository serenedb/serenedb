#include "iresearch/planner/operator/logical_export.hpp"
#include "iresearch/common/serializer/serializer.hpp"
#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry/copy_function_catalog_entry.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

LogicalExport::LogicalExport(CopyFunction function, std::unique_ptr<CopyInfo> copy_info,
                             std::unique_ptr<BoundExportData> exported_tables)
    : LogicalOperator(LogicalOperatorType::LOGICAL_EXPORT), copy_info(std::move(copy_info)),
      function(std::move(function)), exported_tables(std::move(exported_tables)) {
}

LogicalExport::LogicalExport(ClientContext &context, std::unique_ptr<ParseInfo> copy_info_p,
                             std::unique_ptr<ParseInfo> exported_tables_p)
    : LogicalOperator(LogicalOperatorType::LOGICAL_EXPORT),
      copy_info(irs::utils::downCast<CopyInfo>(std::move(copy_info_p))),
      function(GetCopyFunction(context, *copy_info)),
      exported_tables(irs::utils::downCast<BoundExportData>(std::move(exported_tables_p))) {
}

CopyFunction LogicalExport::GetCopyFunction(ClientContext &context, CopyInfo &info) {
	auto &copy_entry = Catalog::GetBuiltinEntry<CopyFunctionCatalogEntry>(context, Identifier(info.format));
	return copy_entry.function;
}

} // namespace duckdb
