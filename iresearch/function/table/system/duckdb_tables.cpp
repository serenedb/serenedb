#include "iresearch/function/table/system_functions.hpp"

#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/client_data.hpp"
#include "iresearch/parser/constraint.hpp"
#include "iresearch/parser/constraints/unique_constraint.hpp"
#include "iresearch/storage/data_table.hpp"
#include "iresearch/storage/table_storage_info.hpp"

namespace duckdb {

struct ListedTable {
	ListedTable(ClientContext &context, TableCatalogEntry &table)
	    : table(table), schema_name(table.ParentSchemaName(CatalogTransaction(table.ParentCatalog(), context))),
	      storage_info(table.GetStorageInfo(context)) {
		auto table_info = table.GetInfo();
		table_info->StripCatalogQualification();
		sql = Value(table_info->ToString());
	}

	TableCatalogEntry &table;
	Value schema_name;
	TableStorageInfo storage_info;
	Value sql;
};

struct DuckDBTablesData : public GlobalTableFunctionState {
	DuckDBTablesData() : offset(0) {
	}

	vector<ListedTable> entries;
	idx_t offset;
};

static unique_ptr<FunctionData> DuckDBTablesBind(ClientContext &context, TableFunctionBindInput &input,
                                                 vector<LogicalType> &return_types, vector<Identifier> &names) {
	names.emplace_back("database_name");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("database_oid");
	return_types.emplace_back(LogicalType::BIGINT);

	names.emplace_back("schema_name");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("schema_oid");
	return_types.emplace_back(LogicalType::BIGINT);

	names.emplace_back("table_name");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("table_oid");
	return_types.emplace_back(LogicalType::BIGINT);

	names.emplace_back("comment");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("tags");
	return_types.emplace_back(LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR));

	names.emplace_back("internal");
	return_types.emplace_back(LogicalType::BOOLEAN);

	names.emplace_back("temporary");
	return_types.emplace_back(LogicalType::BOOLEAN);

	names.emplace_back("has_primary_key");
	return_types.emplace_back(LogicalType::BOOLEAN);

	names.emplace_back("estimated_size");
	return_types.emplace_back(LogicalType::BIGINT);

	names.emplace_back("column_count");
	return_types.emplace_back(LogicalType::BIGINT);

	names.emplace_back("index_count");
	return_types.emplace_back(LogicalType::BIGINT);

	names.emplace_back("check_constraint_count");
	return_types.emplace_back(LogicalType::BIGINT);

	names.emplace_back("sql");
	return_types.emplace_back(LogicalType::VARCHAR);

	auto result = make_uniq<DuckDBSystemIncludeHiddenBindData>();
	result->include_hidden = DuckDBSystemIncludeHiddenBindData::ReadParameter(input);
	return std::move(result);
}

unique_ptr<GlobalTableFunctionState> DuckDBTablesInit(ClientContext &context, TableFunctionInitInput &input) {
	auto result = make_uniq<DuckDBTablesData>();
	auto &bind_data = input.bind_data->Cast<DuckDBSystemIncludeHiddenBindData>();

	// scan all the schemas for tables and collect themand collect them
	CatalogEntryRetriever retriever(NoCheck, context);
	auto schemas = Catalog::GetAllSchemas(retriever, bind_data.include_hidden, bind_data.DatabaseFilter(context));
	for (auto &schema : schemas) {
		Catalog::ScanListedEntries(retriever, schema.get(), CatalogType::TABLE_ENTRY, [&](CatalogEntry &entry) {
			if (entry.type == CatalogType::TABLE_ENTRY) {
				result->entries.emplace_back(context, entry.Cast<TableCatalogEntry>());
			}
		});
	};
	return std::move(result);
}

static idx_t CheckConstraintCount(TableCatalogEntry &table) {
	idx_t check_count = 0;
	for (auto &constraint : table.GetConstraints()) {
		if (constraint->type == ConstraintType::CHECK) {
			check_count++;
		}
	}
	return check_count;
}

void DuckDBTablesFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &data = data_p.global_state->Cast<DuckDBTablesData>();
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
	// schema_name, VARCHAR
	auto &schema_name = output.data[2];
	// schema_oid, BIGINT
	auto &schema_oid = output.data[3];
	// table_name, VARCHAR
	auto &table_name = output.data[4];
	// table_oid, BIGINT
	auto &table_oid = output.data[5];
	// comment, VARCHAR
	auto &comment = output.data[6];
	// tags, MAP(VARCHAR, VARCHAR)
	auto &tags = output.data[7];
	// internal, BOOLEAN
	auto &internal = output.data[8];
	// temporary, BOOLEAN
	auto &temporary = output.data[9];
	// has_primary_key, BOOLEAN
	auto &has_primary_key = output.data[10];
	// estimated_size, BIGINT
	auto &estimated_size = output.data[11];
	// column_count, BIGINT
	auto &column_count = output.data[12];
	// index_count, BIGINT
	auto &index_count = output.data[13];
	// check_constraint_count, BIGINT
	auto &check_constraint_count = output.data[14];
	// sql, VARCHAR
	auto &sql = output.data[15];

	while (data.offset < data.entries.size() && count < STANDARD_VECTOR_SIZE) {
		auto &entry = data.entries[data.offset++];
		auto &table = entry.table;
		auto &storage_info = entry.storage_info;

		database_name.Append(Value(table.catalog.GetName()));
		database_oid.Append(Value::BIGINT(NumericCast<int64_t>(table.catalog.GetOid())));
		schema_name.Append(entry.schema_name);
		schema_oid.Append(Value::BIGINT(NumericCast<int64_t>(table.ParentSchemaOid())));
		table_name.Append(Value(table.name));
		table_oid.Append(Value::BIGINT(NumericCast<int64_t>(table.oid)));
		comment.Append(Value(table.comment));
		tags.Append(Value::MAP(table.tags));
		internal.Append(Value::BOOLEAN(table.internal));
		temporary.Append(Value::BOOLEAN(table.temporary));
		has_primary_key.Append(Value::BOOLEAN(table.HasPrimaryKey()));

		Value card_val = !storage_info.cardinality.IsValid()
		                     ? Value()
		                     : Value::BIGINT(NumericCast<int64_t>(storage_info.cardinality.GetIndex()));
		estimated_size.Append(card_val);
		column_count.Append(Value::BIGINT(NumericCast<int64_t>(table.GetColumns().LogicalColumnCount())));
		index_count.Append(Value::BIGINT(NumericCast<int64_t>(storage_info.index_info.size())));
		check_constraint_count.Append(Value::BIGINT(NumericCast<int64_t>(CheckConstraintCount(table))));
		sql.Append(entry.sql);
		count++;
	}
}

void DuckDBTablesFun::RegisterFunction(BuiltinFunctions &set) {
	auto function =
	    TableFunction(set.SystemObjectName("tables"), {}, DuckDBTablesFunction, DuckDBTablesBind, DuckDBTablesInit);
	function.pushdown_complex_filter = DuckDBSystemIncludeHiddenBindData::PushdownDatabaseFilters;
	function.GetSignature().AddKeywordOnly("include_hidden", LogicalType::BOOLEAN, Value::BOOLEAN(false));
	function.required_capability = RoleCapability::Superuser;
	set.AddFunction(std::move(function));
}

} // namespace duckdb
