#include "iresearch/function/table/system_functions.hpp"

#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/view_catalog_entry.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/client_data.hpp"

namespace duckdb {

struct DuckDBViewsData : public GlobalTableFunctionState {
	DuckDBViewsData() : offset(0) {
	}

	struct ListedView {
		std::reference_wrapper<SchemaCatalogEntry> schema;
		std::reference_wrapper<ViewCatalogEntry> entry;
	};
	std::vector<ListedView> entries;
	std::vector<ColumnIndex> column_ids;
	idx_t offset;
};

static std::unique_ptr<FunctionData> DuckDBViewsBind(ClientContext &context, TableFunctionBindInput &input,
                                                std::vector<LogicalType> &return_types, std::vector<Identifier> &names) {
	names.emplace_back("database_name");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("database_oid");
	return_types.emplace_back(LogicalType::BIGINT);

	names.emplace_back("schema_name");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("schema_oid");
	return_types.emplace_back(LogicalType::BIGINT);

	names.emplace_back("view_name");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("view_oid");
	return_types.emplace_back(LogicalType::BIGINT);

	names.emplace_back("comment");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("tags");
	return_types.emplace_back(LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR));

	names.emplace_back("internal");
	return_types.emplace_back(LogicalType::BOOLEAN);

	names.emplace_back("temporary");
	return_types.emplace_back(LogicalType::BOOLEAN);

	names.emplace_back("column_count");
	return_types.emplace_back(LogicalType::BIGINT);

	names.emplace_back("sql");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("is_bound");
	return_types.emplace_back(LogicalType::BOOLEAN);

	auto result = std::make_unique<DuckDBSystemIncludeHiddenBindData>();
	result->include_hidden = DuckDBSystemIncludeHiddenBindData::ReadParameter(input);
	return std::move(result);
}

std::unique_ptr<GlobalTableFunctionState> DuckDBViewsInit(ClientContext &context, TableFunctionInitInput &input) {
	auto result = std::make_unique<DuckDBViewsData>();

	// scan all the schemas for tables and collect them and collect them
	auto &bind_data = input.bind_data->Cast<DuckDBSystemIncludeHiddenBindData>();
	CatalogEntryRetriever retriever(NoCheck, context);
	auto schemas = Catalog::GetAllSchemas(retriever, bind_data.include_hidden, bind_data.DatabaseFilter(context));
	for (auto &schema : schemas) {
		Catalog::ScanListedEntries(retriever, schema.get(), CatalogType::VIEW_ENTRY, [&](CatalogEntry &entry) {
			if (entry.type == CatalogType::VIEW_ENTRY) {
				result->entries.push_back(DuckDBViewsData::ListedView {schema, entry.Cast<ViewCatalogEntry>()});
			}
		});
	};
	result->column_ids = input.column_indexes;
	return std::move(result);
}

void DuckDBViewsFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &data = data_p.global_state->Cast<DuckDBViewsData>();
	if (data.offset >= data.entries.size()) {
		// finished returning values
		return;
	}
	// start returning values
	// either fill up the chunk or return all the remaining columns
	idx_t count = 0;
	while (data.offset < data.entries.size() && count < STANDARD_VECTOR_SIZE) {
		auto &listed_schema = data.entries[data.offset].schema.get();
		auto &view = data.entries[data.offset++].entry.get();

		for (idx_t c = 0; c < data.column_ids.size(); c++) {
			auto column_id = data.column_ids[c].GetPrimaryIndex();
			auto &col_vector = output.data[c];
			switch (column_id) {
			case 0:
				// database_name, VARCHAR
				col_vector.Append(Value(listed_schema.ParentCatalog().GetName()));
				break;
			case 1:
				// database_oid, BIGINT
				col_vector.Append(Value::BIGINT(NumericCast<int64_t>(listed_schema.ParentCatalog().GetOid())));
				break;
			case 2:
				// schema_name, LogicalType::VARCHAR
				col_vector.Append(Value(listed_schema.name));
				break;
			case 3:
				// schema_oid, LogicalType::BIGINT
				col_vector.Append(Value::BIGINT(NumericCast<int64_t>(listed_schema.oid)));
				break;
			case 4:
				// view_name, LogicalType::VARCHAR
				col_vector.Append(Value(view.name));
				break;
			case 5:
				// view_oid, LogicalType::BIGINT
				col_vector.Append(Value::BIGINT(NumericCast<int64_t>(view.oid)));
				break;
			case 6:
				// comment, LogicalType::VARCHAR
				col_vector.Append(Value(view.comment));
				break;
			case 7:
				// tags, LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR)
				col_vector.Append(Value::MAP(view.tags));
				break;
			case 8:
				// internal, LogicalType::BOOLEAN
				col_vector.Append(Value::BOOLEAN(view.internal));
				break;
			case 9:
				// temporary, LogicalType::BOOLEAN
				col_vector.Append(Value::BOOLEAN(view.temporary));
				break;
			case 10: {
				// column_count, LogicalType::BIGINT
				// make sure the view is bound so we know the columns it emits
				auto columns = view.GetColumnInfo();
				Value column_count;
				if (columns) {
					column_count = Value::BIGINT(NumericCast<int64_t>(columns->types.size()));
				}
				col_vector.Append(column_count);
				break;
			}
			case 11:
				// sql, LogicalType::VARCHAR
				col_vector.Append(Value(view.ToSQL()));
				break;
			case 12: {
				// is_bound, LogicalType::BOOLEAN
				auto columns = view.GetColumnInfo();
				col_vector.Append(Value::BOOLEAN(columns.get()));
				break;
			}
			default:
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Unsupported column index for duckdb_views"));
			}
		}
		count++;
	}
}

void DuckDBViewsFun::RegisterFunction(BuiltinFunctions &set) {
	TableFunction duckdb_views(set.SystemObjectName("views"), {}, DuckDBViewsFunction, DuckDBViewsBind,
	                           DuckDBViewsInit);
	duckdb_views.projection_pushdown = true;
	duckdb_views.pushdown_complex_filter = DuckDBSystemIncludeHiddenBindData::PushdownDatabaseFilters;
	duckdb_views.GetSignature().AddKeywordOnly("include_hidden", LogicalType::BOOLEAN, Value::BOOLEAN(false));
	duckdb_views.required_capability = RoleCapability::Superuser;
	set.AddFunction(std::move(duckdb_views));
}

} // namespace duckdb
