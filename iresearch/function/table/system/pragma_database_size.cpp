#include "iresearch/catalog/catalog.hpp"
#include "iresearch/common/error_data.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/function/table/listing_function.hpp"
#include "iresearch/function/table/system_functions.hpp"
#include "iresearch/logging/logger.hpp"
#include "iresearch/main/attached_database.hpp"
#include "iresearch/main/database_manager.hpp"
#include "iresearch/storage/buffer_manager.hpp"
#include "iresearch/storage/database_size.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {
namespace {

struct ListedDatabaseSize {
	Identifier name;
	DatabaseSize size;
	std::string memory_usage;
	std::string memory_limit;
};

constexpr std::tuple DATABASE_SIZE_COLUMNS {
    Col {"database_name", &ListedDatabaseSize::name},
    Col {"database_size", [](auto &row) { return StringUtil::BytesToHumanReadableString(row.size.bytes); }},
    Col {"block_size", [](auto &row) { return row.size.block_size; }},
    Col {"total_blocks", [](auto &row) { return row.size.total_blocks; }},
    Col {"used_blocks", [](auto &row) { return row.size.used_blocks; }},
    Col {"free_blocks", [](auto &row) { return row.size.free_blocks; }},
    Col {"wal_size",
         [](auto &row) {
	         return row.size.wal_size == idx_t(-1)
	                    ? std::nullopt
	                    : std::optional {StringUtil::BytesToHumanReadableString(row.size.wal_size)};
         }},
    Col {"memory_usage", &ListedDatabaseSize::memory_usage},
    Col {"memory_limit", &ListedDatabaseSize::memory_limit},
};

ListedRows<ListedDatabaseSize> ListDatabaseSizes(ClientContext &context, TableFunctionInitInput &) {
	auto &buffer_manager = BufferManager::GetBufferManager(DatabaseInstance::GetDatabase(context));
	const auto memory_usage = StringUtil::BytesToHumanReadableString(buffer_manager.GetUsedMemory());
	const auto max_memory = buffer_manager.GetMaxMemory();
	const auto memory_limit =
	    max_memory == idx_t(-1) ? "Unlimited" : StringUtil::BytesToHumanReadableString(max_memory);
	std::vector<ListedDatabaseSize> rows;
	for (auto &database : DatabaseManager::Get(context).GetDatabases(context)) {
		auto &db = *database;
		if (db.IsSystem() || db.IsTemporary() || db.GetVisibility() == AttachVisibility::HIDDEN) {
			continue;
		}
		try {
			rows.emplace_back(db.GetName(), db.GetCatalog().GetDatabaseSize(context), memory_usage, memory_limit);
		} catch (const InterruptException &) {
			throw;
		} catch (const std::exception &ex) {
			auto message = absl::StrCat("catalog listing skipped database \"",
			                            SQLQuotedIdentifier::ToString(db.GetName()), "\": ", ErrorData(ex).Message());
			if (!context.EmitWarning(message.c_str(), {})) {
				DUCKDB_LOG_DEBUG(context, message);
			}
		}
	}
	return rows;
}

} // namespace

void PragmaDatabaseSize::RegisterFunction(BuiltinFunctions &set) {
	auto function = ListingFunction<DATABASE_SIZE_COLUMNS, ListDatabaseSizes>("pragma_database_size");
	function.required_capability = RoleCapability::Superuser;
	set.AddFunction(std::move(function));
}

} // namespace duckdb
