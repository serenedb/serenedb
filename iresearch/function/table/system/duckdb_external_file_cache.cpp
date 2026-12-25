#include "iresearch/function/table/listing_function.hpp"
#include "iresearch/function/table/system_functions.hpp"
#include "iresearch/storage/external_file_cache/external_file_cache.hpp"

namespace duckdb {
namespace {

constexpr std::tuple EXTERNAL_FILE_CACHE_COLUMNS {
    Col {"path", &CachedFileInformation::path},
    Col {"nr_bytes", &CachedFileInformation::nr_bytes},
    Col {"location", &CachedFileInformation::location},
    Col {"loaded", &CachedFileInformation::loaded},
    Col {"spilled", &CachedFileInformation::spilled},
};

ListedRows<CachedFileInformation> ListExternalFileCache(ClientContext &context, TableFunctionInitInput &) {
	return ExternalFileCache::Get(context).GetCachedFileInformation();
}

} // namespace

void DuckDBExternalFileCacheFun::RegisterFunction(BuiltinFunctions &set) {
	auto function = ListingFunction<EXTERNAL_FILE_CACHE_COLUMNS, ListExternalFileCache>("sdb_external_file_cache");
	function.required_capability = RoleCapability::Superuser;
	set.AddFunction(std::move(function));
}

} // namespace duckdb
