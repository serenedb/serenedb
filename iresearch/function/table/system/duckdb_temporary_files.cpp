#include "iresearch/function/table/listing_function.hpp"
#include "iresearch/function/table/system_functions.hpp"
#include "iresearch/storage/buffer_manager.hpp"

namespace duckdb {
namespace {

constexpr std::tuple TEMPORARY_FILE_COLUMNS {
    Col {"path", &TemporaryFileInformation::path},
    Col {"size", &TemporaryFileInformation::size},
};

ListedRows<TemporaryFileInformation> ListTemporaryFiles(ClientContext &context, TableFunctionInitInput &) {
	return BufferManager::GetBufferManager(context).GetTemporaryFiles();
}

} // namespace

void DuckDBTemporaryFilesFun::RegisterFunction(BuiltinFunctions &set) {
	auto function = ListingFunction<TEMPORARY_FILE_COLUMNS, ListTemporaryFiles>("sdb_temporary_files");
	function.required_capability = RoleCapability::Superuser;
	set.AddFunction(std::move(function));
}

} // namespace duckdb
