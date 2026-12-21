#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/http/client.hpp"
#include <string>
#include "iresearch/common/vector/string_vector.hpp"
#include "iresearch/common/vector/struct_vector.hpp"
#include "iresearch/common/vector/list_vector.hpp"
#include "iresearch/common/vector/map_vector.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"

#include "iresearch/iceberg/function/iceberg_functions.hpp"
#include "iresearch/iceberg/common/iceberg_utils.hpp"
#include "iresearch/iceberg/catalog/rest/api/catalog_api.hpp"
#include "iresearch/iceberg/catalog/rest/api/catalog_utils.hpp"
#include "iresearch/iceberg/catalog/rest/api/url_utils.hpp"
#include "iresearch/iceberg/catalog/rest/iceberg_catalog.hpp"
#include "iresearch/iceberg/catalog/rest/catalog_entry/schema/iceberg_schema_entry.hpp"
#include "iresearch/iceberg/catalog/rest/catalog_entry/table/iceberg_table_schema_version.hpp"
#include "iresearch/iceberg/rest_catalog/objects/list.hpp"
#include "iresearch/common/json_document.hpp"

namespace duckdb {

struct IcebergLoadTableResponseBindData : public TableFunctionData {
	IcebergTableSchemaVersion &table_entry;
	IcebergCatalog &ic_catalog;
	IcebergSchemaEntry &ic_schema;

	IcebergLoadTableResponseBindData(IcebergTableSchemaVersion &table_entry, IcebergCatalog &ic_catalog,
	                                 IcebergSchemaEntry &ic_schema)
	    : table_entry(table_entry), ic_catalog(ic_catalog), ic_schema(ic_schema) {
	}
};

struct IcebergLoadTableResponseGlobalState : public GlobalTableFunctionState {
	bool done = false;

	static std::unique_ptr<GlobalTableFunctionState> Init(ClientContext &context, TableFunctionInitInput &input) {
		return std::make_unique<IcebergLoadTableResponseGlobalState>();
	}
};

static irs::http::Response MakeRequest(ClientContext &context, const IcebergLoadTableResponseBindData &bind_data) {
	auto &ic_catalog = bind_data.ic_catalog;
	auto &ic_schema = bind_data.ic_schema;
	auto &ic_table_entry = bind_data.table_entry;

	auto url_builder = ic_catalog.GetBaseUrl();
	url_builder.AddPrefixComponents(ic_catalog.prefix);
	url_builder.AddPathComponent(IRCPathComponent::RegularComponent("namespaces"));
	url_builder.AddPathComponent(
	    IRCPathComponent::NamespaceComponent(ic_schema.namespace_items, ic_catalog.namespace_separator));
	url_builder.AddPathComponent(IRCPathComponent::RegularComponent("tables"));
	url_builder.AddPathComponent(IRCPathComponent::RegularComponent(ic_table_entry.name.GetIdentifierName()));

	irs::http::HeaderMap headers;
	if (ic_catalog.attach_options.access_mode == IRCAccessDelegationMode::VENDED_CREDENTIALS) {
		headers.Insert("X-Iceberg-Access-Delegation", "vended-credentials");
	}
	irs::http::Response response =
	    ic_catalog.auth_handler->Request(irs::http::Method::Get, context, url_builder, headers);
	if (!response.Success()) {
		THROW_SQL_ERROR(ERR_CODE(irs::pg::ErrcodeForHttpStatus(response.status)),
		                ERR_MSG("GET request to '", url_builder.GetURLEncoded(), "' failed with status ",
		                        magic_enum::enum_name(ToHTTPStatusCode(response.status)), ": ", response.body));
	}
	return response;
}

static std::unique_ptr<FunctionData> IcebergLoadTableResponseBind(ClientContext &context, TableFunctionBindInput &input,
                                                             std::vector<LogicalType> &return_types,
                                                             std::vector<Identifier> &names) {
	auto input_string = input.inputs[0].ToString();
	auto qualified_name = QualifiedName::ParseComponents(input_string);

	if (qualified_name.size() != 3) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_NAME),
		                ERR_MSG("Expected fully qualified table name (catalog.schema.table), got: ", input_string));
	}

	EntryLookupInfo table_lookup(CatalogType::TABLE_ENTRY,
	                             QualifiedName(qualified_name[0], qualified_name[1], qualified_name[2]));
	CatalogEntryRetriever own_retriever(context);
	auto &retriever = input.binder ? input.binder->EntryRetriever() : own_retriever;
	auto catalog_entry = retriever.GetEntry(AclMode::NoRights, table_lookup, OnEntryNotFound::THROW_EXCEPTION);

	if (catalog_entry->type != CatalogType::TABLE_ENTRY) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE), ERR_MSG("'", input_string, "' is not a table"));
	}
	auto &table = catalog_entry->Cast<TableCatalogEntry>();
	if (table.catalog.GetCatalogType() != "iceberg") {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
		                ERR_MSG("Table '", input_string, "' is not an Iceberg REST catalog table"));
	}

	auto &table_entry = catalog_entry->Cast<IcebergTableSchemaVersion>();
	auto &ic_catalog = table_entry.catalog.Cast<IcebergCatalog>();
	auto &ic_schema = table_entry.ParentSchema(context).Cast<IcebergSchemaEntry>();

	auto ret = std::make_unique<IcebergLoadTableResponseBindData>(table_entry, ic_catalog, ic_schema);

	// metadata_location
	names.push_back("metadata_location");
	return_types.push_back(LogicalType::VARCHAR);

	// metadata (JSON)
	names.push_back("metadata");
	return_types.push_back(LogicalType::VARIANT());

	// config
	names.push_back("config");
	return_types.push_back(LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR));

	// storage_credentials
	names.push_back("storage_credentials");
	auto credential_struct = LogicalType::STRUCT({
	    {"prefix", LogicalType::VARCHAR},
	    {"config", LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR)},
	});
	return_types.push_back(LogicalType::LIST(credential_struct));

	// request_url
	names.push_back("request_url");
	return_types.push_back(LogicalType::VARCHAR);

	return std::move(ret);
}

static void OutputMap(const case_insensitive_map_t<std::string> &config, Vector &config_vec) {
	auto config_count = config.size();
	ListVector::Reserve(config_vec, config_count);
	auto &config_key_vec = MapVector::GetKeys(config_vec);
	auto &config_val_vec = MapVector::GetValues(config_vec);
	idx_t config_idx = 0;
	for (auto &kv : config) {
		FlatVector::GetDataMutable<string_t>(config_key_vec)[config_idx] =
		    StringVector::AddString(config_key_vec, kv.first);
		FlatVector::GetDataMutable<string_t>(config_val_vec)[config_idx] =
		    StringVector::AddString(config_val_vec, kv.second);
		config_idx++;
	}
	ListVector::SetListSize(config_vec, config_count);
	auto &config_list_data = FlatVector::GetDataMutable<list_entry_t>(config_vec)[0];
	config_list_data.offset = 0;
	config_list_data.length = config_count;
}

static void IcebergLoadTableResponseFunction(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	auto &bind_data = data.bind_data->Cast<IcebergLoadTableResponseBindData>();
	auto &global_state = data.global_state->Cast<IcebergLoadTableResponseGlobalState>();

	if (global_state.done) {
		return;
	}
	global_state.done = true;

	auto response = MakeRequest(context, bind_data);

	// Parse the response as JSON
	auto doc = ICUtils::APIResultToDoc(response.body);
	auto root = doc->GetRoot();

	auto load_result = rest_api_objects::LoadTableResult::FromJSON(root);

	output.SetChildCardinality(1);

	// metadata_location
	auto &metadata_location_vector = output.data[0];
	if (load_result.metadata_location) {
		FlatVector::GetDataMutable<string_t>(metadata_location_vector)[0] =
		    StringVector::AddString(metadata_location_vector, *load_result.metadata_location);
	} else {
		FlatVector::ValidityMutable(metadata_location_vector).SetInvalid(0);
	}

	// metadata (VARIANT)
	auto &metadata_vector = output.data[1];
	{
		auto metadata_val = root.GetMember("metadata");
		if (metadata_val.IsValid()) {
			Vector json_vec(LogicalType::JSON(), 1);
			FlatVector::GetDataMutable<string_t>(json_vec)[0] =
			    StringVector::AddString(json_vec, metadata_val.ToString());
			VectorOperations::Cast(context, json_vec, metadata_vector, 1);
		}
	}

	// config MAP(VARCHAR, VARCHAR)
	auto &config_vector = output.data[2];
	if (load_result.config) {
		OutputMap(*load_result.config, config_vector);
	} else {
		FlatVector::ValidityMutable(config_vector).SetInvalid(0);
	}

	// storage_credentials LIST(STRUCT(prefix, config))
	auto &storage_credentials_vector = output.data[3];

	if (auto &credentials = load_result.storage_credentials) {
		auto &storage_credentials = *credentials;
		auto cred_count = storage_credentials.size();
		ListVector::Reserve(storage_credentials_vector, cred_count);
		auto &cred_entry = ListVector::GetChildMutable(storage_credentials_vector);
		auto &prefix_vec = StructVector::GetEntries(cred_entry)[0];
		auto &cred_config_vec = StructVector::GetEntries(cred_entry)[1];

		for (idx_t struct_idx = 0; struct_idx < cred_count; struct_idx++) {
			auto &cred = storage_credentials[struct_idx];

			// prefix
			FlatVector::GetDataMutable<string_t>(prefix_vec)[struct_idx] =
			    StringVector::AddString(prefix_vec, cred.prefix);

			// config map for this credential
			OutputMap(cred.config, cred_config_vec);

			auto inner_config_count = cred.config.size();
			ListVector::Reserve(cred_config_vec, inner_config_count);
			auto &inner_key_vec = MapVector::GetKeys(cred_config_vec);
			auto &inner_val_vec = MapVector::GetValues(cred_config_vec);
			idx_t cred_config_idx = 0;
			for (auto &kv : cred.config) {
				FlatVector::GetDataMutable<string_t>(inner_key_vec)[cred_config_idx] =
				    StringVector::AddString(inner_key_vec, kv.first);
				FlatVector::GetDataMutable<string_t>(inner_val_vec)[cred_config_idx] =
				    StringVector::AddString(inner_val_vec, kv.second);
				cred_config_idx++;
			}
			ListVector::SetListSize(cred_config_vec, inner_config_count);
			auto &inner_list_data = FlatVector::GetDataMutable<list_entry_t>(cred_config_vec)[struct_idx];
			inner_list_data.offset = 0;
			inner_list_data.length = inner_config_count;
		}
		ListVector::SetListSize(storage_credentials_vector, cred_count);

		auto &cred_list_data = FlatVector::GetDataMutable<list_entry_t>(storage_credentials_vector)[0];
		cred_list_data.offset = 0;
		cred_list_data.length = cred_count;
	} else {
		FlatVector::ValidityMutable(storage_credentials_vector).SetInvalid(0);
	}

	// request_url
	auto &request_endpoint_vector = output.data[4];
	FlatVector::GetDataMutable<string_t>(request_endpoint_vector)[0] =
	    StringVector::AddString(request_endpoint_vector, response.url);
}

TableFunctionSet IcebergFunctions::GetIcebergLoadTableResponseFunction() {
	TableFunctionSet function_set("iceberg_load_table_response");

	auto fun = TableFunction(FunctionSignature().AddPositionalOnly("path", LogicalType::VARCHAR),
	                         IcebergLoadTableResponseFunction, IcebergLoadTableResponseBind,
	                         IcebergLoadTableResponseGlobalState::Init);
	fun.required_capability = RoleCapability::Superuser;
	function_set.AddFunction(fun);

	return function_set;
}

} // namespace duckdb
