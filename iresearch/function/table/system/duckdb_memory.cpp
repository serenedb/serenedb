#include "iresearch/function/table/listing_function.hpp"
#include "iresearch/function/table/system_functions.hpp"
#include "iresearch/storage/buffer_manager.hpp"

#include <magic_enum/magic_enum.hpp>

namespace duckdb {
namespace {

int64_t ClampReportedMemory(idx_t memory_usage) {
	if (memory_usage > static_cast<idx_t>(std::numeric_limits<int64_t>::max())) {
		return 0;
	}
	return UnsafeNumericCast<int64_t>(memory_usage);
}

constexpr std::tuple MEMORY_COLUMNS {
    Col {"tag", [](auto &row) { return magic_enum::enum_name(row.tag); }},
    Col {"memory_usage_bytes", [](auto &row) { return ClampReportedMemory(row.size); }},
    Col {"temporary_storage_bytes", [](auto &row) { return ClampReportedMemory(row.evicted_data); }},
};

ListedRows<MemoryInformation> ListMemory(ClientContext &context, TableFunctionInitInput &) {
	return BufferManager::GetBufferManager(context).GetMemoryUsageInfo();
}

} // namespace

void DuckDBMemoryFun::RegisterFunction(BuiltinFunctions &set) {
	set.AddFunction(ListingFunction<MEMORY_COLUMNS, ListMemory>("sdb_memory"));
}

} // namespace duckdb
