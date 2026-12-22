#include "server/function/table/listing_function.hpp"
#include "server/catalog/sdb/functions/system_functions.hpp"
#include "server/database/database.hpp"
#include "iresearch/utils/system/platform.hpp"

#include <cstdint>

#include "build_commit.h"

namespace duckdb {

namespace {

constexpr std::tuple VERSION_COLUMNS {
    Col {"library_version", [](auto &) { return DuckDB::LibraryVersion(); }},
    Col {"source_id", [](auto &) { return DuckDB::SourceID(); }},
    Col {"codename", [](auto &) { return std::optional<std::string_view> {}; }},
};

constexpr std::tuple PLATFORM_COLUMNS {
    Col {"platform", [](auto &) { return DuckDB::Platform(); }},
};

} // namespace

void PragmaVersion::RegisterFunction(BuiltinFunctions &set) {
	set.AddFunction(ListingFunction<VERSION_COLUMNS, ListOneRow>("pragma_version"));
}

idx_t DuckDB::StandardVectorSize() {
	return STANDARD_VECTOR_SIZE;
}

const char *DuckDB::SourceID() {
	return SERENEDB_COMMIT;
}

const char *DuckDB::LibraryVersion() {
	return SERENEDB_VERSION;
}

std::string DuckDB::Platform() {
	return DuckDBPlatform();
}

void PragmaPlatform::RegisterFunction(BuiltinFunctions &set) {
	set.AddFunction(ListingFunction<PLATFORM_COLUMNS, ListOneRow>("pragma_platform"));
}

} // namespace duckdb
