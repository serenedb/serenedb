#include "iresearch/function/table/system_functions.hpp"

#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry/coordinate_system_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/type_catalog_entry.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/client_data.hpp"

namespace duckdb {

struct DuckDBCoordinateSystemsData : public GlobalTableFunctionState {
	DuckDBCoordinateSystemsData() : offset(0) {
	}

	struct ListedCoordinateSystem {
		std::reference_wrapper<SchemaCatalogEntry> schema;
		std::reference_wrapper<CoordinateSystemCatalogEntry> entry;
	};
	std::vector<ListedCoordinateSystem> entries;
	idx_t offset;
	irs::containers::NodeHashSet<int64_t> oids;
};

static std::unique_ptr<FunctionData> DuckDBCoordinateSystemsBind(ClientContext &context, TableFunctionBindInput &input,
                                                            std::vector<LogicalType> &return_types,
                                                            std::vector<Identifier> &names) {
	names.emplace_back("database_name");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("database_oid");
	return_types.emplace_back(LogicalType::BIGINT);

	names.emplace_back("schema_name");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("schema_oid");
	return_types.emplace_back(LogicalType::BIGINT);

	names.emplace_back("crs_oid");
	return_types.emplace_back(LogicalType::BIGINT);

	names.emplace_back("crs_name");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("auth_name");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("auth_code");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("projjson");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("wkt2_2019");
	return_types.emplace_back(LogicalType::VARCHAR);

	return nullptr;
}

static std::unique_ptr<GlobalTableFunctionState> DuckDBCoordinateSystemsInit(ClientContext &context,
                                                                        TableFunctionInitInput &input) {
	auto result = std::make_unique<DuckDBCoordinateSystemsData>();
	CatalogEntryRetriever retriever(NoCheck, context);
	auto schemas = Catalog::GetAllSchemas(retriever, false, nullptr, {CatalogType::COORDINATE_SYSTEM_ENTRY});
	for (auto &schema : schemas) {
		Catalog::ScanListedEntries(retriever, schema.get(), CatalogType::COORDINATE_SYSTEM_ENTRY,
		                           [&](CatalogEntry &entry) {
			                           result->entries.push_back(DuckDBCoordinateSystemsData::ListedCoordinateSystem {
			                               schema, entry.Cast<CoordinateSystemCatalogEntry>()});
		                           });
	};
	return std::move(result);
}

static void DuckDBCoordinateSystemsFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &data = data_p.global_state->Cast<DuckDBCoordinateSystemsData>();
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
	// crs_oid, BIGINT
	auto &crs_oid = output.data[4];
	// crs_name, VARCHAR
	auto &crs_name = output.data[5];
	// auth_name, VARCHAR
	auto &auth_name = output.data[6];
	// auth_code, VARCHAR
	auto &auth_code = output.data[7];
	// projjson, VARCHAR
	auto &projjson = output.data[8];
	// wkt2_2019, VARCHAR
	auto &wkt2_2019 = output.data[9];

	while (data.offset < data.entries.size() && count < STANDARD_VECTOR_SIZE) {
		auto &listed_schema = data.entries[data.offset].schema.get();
		auto &crs_entry = data.entries[data.offset++].entry.get();

		database_name.Append(Value(listed_schema.ParentCatalog().GetName()));
		database_oid.Append(Value::BIGINT(NumericCast<int64_t>(listed_schema.ParentCatalog().GetOid())));
		schema_name.Append(Value(listed_schema.name));
		schema_oid.Append(Value::BIGINT(NumericCast<int64_t>(listed_schema.oid)));
		int64_t oid = NumericCast<int64_t>(crs_entry.oid);
		Value oid_val;
		if (data.oids.find(oid) == data.oids.end()) {
			data.oids.insert(oid);
			oid_val = Value::BIGINT(oid);
		} else {
			oid_val = Value();
		}
		crs_oid.Append(oid_val);
		crs_name.Append(Value(crs_entry.name));
		auth_name.Append(Value(crs_entry.authority));
		auth_code.Append(Value(crs_entry.code));
		projjson.Append(Value(crs_entry.projjson_definition));
		wkt2_2019.Append(Value(crs_entry.wkt2_2019_definition));

		count++;
	}
}

void DuckDBCoordinateSystemsFun::RegisterFunction(BuiltinFunctions &set) {
	TableFunction fn(Identifier("sdb_coordinate_systems"), {}, DuckDBCoordinateSystemsFunction,
	                 DuckDBCoordinateSystemsBind, DuckDBCoordinateSystemsInit);
	fn.required_capability = RoleCapability::Superuser;
	set.AddFunction(fn);
}

} // namespace duckdb
