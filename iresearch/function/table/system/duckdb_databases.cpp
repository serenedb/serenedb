#include "iresearch/function/table/system_functions.hpp"
#include "iresearch/catalog/catalog.hpp"
#include "iresearch/main/database_manager.hpp"
#include "iresearch/main/attached_database.hpp"

namespace duckdb {

struct DuckDBDatabasesData : public GlobalTableFunctionState {
	DuckDBDatabasesData() : offset(0) {
	}

	std::vector<std::shared_ptr<AttachedDatabase>> entries;
	idx_t offset;
};

static std::unique_ptr<FunctionData> DuckDBDatabasesBind(ClientContext &context, TableFunctionBindInput &input,
                                                    std::vector<LogicalType> &return_types, std::vector<Identifier> &names) {
	names.emplace_back("database_name");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("database_oid");
	return_types.emplace_back(LogicalType::BIGINT);

	names.emplace_back("path");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("comment");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("tags");
	return_types.emplace_back(LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR));

	names.emplace_back("internal");
	return_types.emplace_back(LogicalType::BOOLEAN);

	names.emplace_back("type");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("readonly");
	return_types.emplace_back(LogicalType::BOOLEAN);

	names.emplace_back("options");
	return_types.emplace_back(LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR));
	auto result = std::make_unique<DuckDBSystemIncludeHiddenBindData>();
	result->include_hidden = DuckDBSystemIncludeHiddenBindData::ReadParameter(input);
	return std::move(result);
}

std::unique_ptr<GlobalTableFunctionState> DuckDBDatabasesInit(ClientContext &context, TableFunctionInitInput &input) {
	auto result = std::make_unique<DuckDBDatabasesData>();
	auto &bind_data = input.bind_data->Cast<DuckDBSystemIncludeHiddenBindData>();

	// scan all the schemas for tables and collect them and collect them
	auto &db_manager = DatabaseManager::Get(context);
	result->entries = db_manager.GetDatabases(context);
	auto needs_database = bind_data.DatabaseFilter(context);
	std::erase_if(result->entries, [&](const std::shared_ptr<AttachedDatabase> &entry) {
		return (!bind_data.include_hidden && entry->GetVisibility() == AttachVisibility::HIDDEN) ||
		       (needs_database && !needs_database(*entry));
	});
	return std::move(result);
}

void DuckDBDatabasesFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &data = data_p.global_state->Cast<DuckDBDatabasesData>();
	if (data.offset >= data.entries.size()) {
		// finished returning values
		return;
	}
	// start returning values
	// either fill up the chunk or return all the remaining columns
	idx_t count = 0;

	// database_name, VARCHAR
	auto &database_name = output.data[0];
	// database_oid, BIGINT
	auto &database_oid = output.data[1];
	// path, VARCHAR
	auto &path = output.data[2];
	// comment, VARCHAR
	auto &comment = output.data[3];
	// tags, MAP
	auto &tags = output.data[4];
	// internal, BOOLEAN
	auto &internal = output.data[5];
	// type, VARCHAR
	auto &type = output.data[6];
	// readonly, BOOLEAN
	auto &readonly = output.data[7];
	// options, MAP
	auto &options = output.data[8];

	while (data.offset < data.entries.size() && count < STANDARD_VECTOR_SIZE) {
		auto &entry = data.entries[data.offset++];
		auto &attached = *entry;
		auto &catalog = attached.GetCatalog();

		database_name.Append(Value(attached.GetName()));
		database_oid.Append(Value::BIGINT(NumericCast<int64_t>(attached.oid)));
		bool is_internal = attached.IsSystem() || attached.IsTemporary();
		bool is_readonly = attached.IsReadOnly();
		Value db_path;
		if (!is_internal && !catalog.InMemory()) {
			db_path = Value(catalog.GetDBPath());
		}
		path.Append(db_path);
		comment.Append(Value(attached.comment));
		tags.Append(Value::MAP(attached.tags));
		internal.Append(Value::BOOLEAN(is_internal));
		type.Append(Value(catalog.GetCatalogType()));
		readonly.Append(Value::BOOLEAN(is_readonly));
		InsertionOrderPreservingMap<std::string> options_map;
		for (const auto &option : attached.GetAttachOptions()) {
			options_map.insert(option.first, option.second.ToString());
		}
		options.Append(Value::MAP(options_map));

		count++;
	}
}

void DuckDBDatabasesFun::RegisterFunction(BuiltinFunctions &set) {
	TableFunction fn(set.SystemObjectName("databases"), {}, DuckDBDatabasesFunction, DuckDBDatabasesBind,
	                 DuckDBDatabasesInit);
	fn.GetSignature().AddKeywordOnly("include_hidden", LogicalType::BOOLEAN, Value::BOOLEAN(false));
	fn.pushdown_complex_filter = DuckDBSystemIncludeHiddenBindData::PushdownDatabaseFilters;
	fn.required_capability = RoleCapability::Superuser;
	set.AddFunction(fn);
}

} // namespace duckdb
