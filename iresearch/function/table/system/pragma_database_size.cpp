#include "iresearch/function/table/system_functions.hpp"
#include "iresearch/catalog/catalog.hpp"

#include "iresearch/common/error_data.hpp"
#include "iresearch/common/exception.hpp"
#include <string>
#include "iresearch/common/string_util.hpp"
#include "iresearch/logging/logger.hpp"
#include "iresearch/main/attached_database.hpp"
#include "iresearch/main/database_manager.hpp"
#include "iresearch/storage/buffer_manager.hpp"
#include "iresearch/storage/block_manager.hpp"
#include "iresearch/storage/database_size.hpp"
#include "iresearch/storage/storage_info.hpp"
#include "iresearch/common/sql_identifier.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

struct ListedDatabaseSize {
	Identifier name;
	DatabaseSize size;
};

struct PragmaDatabaseSizeData : public GlobalTableFunctionState {
	PragmaDatabaseSizeData() : index(0) {
	}

	idx_t index;
	std::vector<ListedDatabaseSize> databases;
	Value memory_usage;
	Value memory_limit;
};

static std::unique_ptr<FunctionData> PragmaDatabaseSizeBind(ClientContext &context, TableFunctionBindInput &input,
                                                       std::vector<LogicalType> &return_types, std::vector<Identifier> &names) {
	names.emplace_back("database_name");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("database_size");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("block_size");
	return_types.emplace_back(LogicalType::BIGINT);

	names.emplace_back("total_blocks");
	return_types.emplace_back(LogicalType::BIGINT);

	names.emplace_back("used_blocks");
	return_types.emplace_back(LogicalType::BIGINT);

	names.emplace_back("free_blocks");
	return_types.emplace_back(LogicalType::BIGINT);

	names.emplace_back("wal_size");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("memory_usage");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("memory_limit");
	return_types.emplace_back(LogicalType::VARCHAR);

	return nullptr;
}

std::unique_ptr<GlobalTableFunctionState> PragmaDatabaseSizeInit(ClientContext &context, TableFunctionInitInput &input) {
	auto result = std::make_unique<PragmaDatabaseSizeData>();
	for (auto &database : DatabaseManager::Get(context).GetDatabases(context)) {
		auto &db = *database;
		if (db.IsSystem() || db.IsTemporary() || db.GetVisibility() == AttachVisibility::HIDDEN) {
			continue;
		}
		try {
			result->databases.push_back({db.GetName(), db.GetCatalog().GetDatabaseSize(context)});
		} catch (const irs::SqlException &ex) {
			if (ex.Error().errcode == ERRCODE_QUERY_CANCELED) {
				throw;
			}
			auto message = absl::StrCat("catalog listing skipped database \"",
			                            SQLQuotedIdentifier::ToString(db.GetName()), "\": ", ErrorData(ex).Message());
			if (!context.EmitNotice(irs::pg::NoticeLevel::Warning,
			                        SQL_ERROR_DATA(ERR_CODE(ERRCODE_WARNING), ERR_MSG(message)))) {
				DUCKDB_LOG_DEBUG(context, message);
			}
		} catch (const std::exception &ex) {
			auto message = absl::StrCat("catalog listing skipped database \"",
			                            SQLQuotedIdentifier::ToString(db.GetName()), "\": ", ErrorData(ex).Message());
			if (!context.EmitNotice(irs::pg::NoticeLevel::Warning,
			                        SQL_ERROR_DATA(ERR_CODE(ERRCODE_WARNING), ERR_MSG(message)))) {
				DUCKDB_LOG_DEBUG(context, message);
			}
		}
	}
	auto &buffer_manager = BufferManager::GetBufferManager(context);
	result->memory_usage = Value(StringUtil::BytesToHumanReadableString(buffer_manager.GetUsedMemory()));
	auto max_memory = buffer_manager.GetMaxMemory();
	result->memory_limit =
	    max_memory == (idx_t)-1 ? Value("Unlimited") : Value(StringUtil::BytesToHumanReadableString(max_memory));

	return std::move(result);
}

void PragmaDatabaseSizeFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &data = data_p.global_state->Cast<PragmaDatabaseSizeData>();
	idx_t row = 0;

	auto &database_name = output.data[0];
	auto &database_size = output.data[1];
	auto &block_size = output.data[2];
	auto &total_blocks = output.data[3];
	auto &used_blocks = output.data[4];
	auto &free_blocks = output.data[5];
	auto &wal_size = output.data[6];
	auto &memory_usage = output.data[7];
	auto &memory_limit = output.data[8];

	for (; data.index < data.databases.size() && row < STANDARD_VECTOR_SIZE; data.index++) {
		auto &ds = data.databases[data.index].size;
		database_name.Append(Value(data.databases[data.index].name));
		database_size.Append(Value(StringUtil::BytesToHumanReadableString(ds.bytes)));
		block_size.Append(Value::BIGINT(NumericCast<int64_t>(ds.block_size)));
		total_blocks.Append(Value::BIGINT(NumericCast<int64_t>(ds.total_blocks)));
		used_blocks.Append(Value::BIGINT(NumericCast<int64_t>(ds.used_blocks)));
		free_blocks.Append(Value::BIGINT(NumericCast<int64_t>(ds.free_blocks)));
		wal_size.Append(ds.wal_size == idx_t(-1) ? Value()
		                                         : Value(StringUtil::BytesToHumanReadableString(ds.wal_size)));
		memory_usage.Append(data.memory_usage);
		memory_limit.Append(data.memory_limit);
		row++;
	}
}

void PragmaDatabaseSize::RegisterFunction(BuiltinFunctions &set) {
	TableFunction database_size("pragma_database_size", {}, PragmaDatabaseSizeFunction, PragmaDatabaseSizeBind,
	                            PragmaDatabaseSizeInit);
	database_size.required_capability = RoleCapability::Superuser;
	set.AddFunction(database_size);
}

} // namespace duckdb
