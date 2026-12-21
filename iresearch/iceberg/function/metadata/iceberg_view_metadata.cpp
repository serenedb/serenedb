#include "iresearch/catalog/catalog_entry/view_catalog_entry.hpp"
#include "iresearch/http/client.hpp"
#include <string>
#include "iresearch/common/vector_operations/vector_operations.hpp"

#include "iresearch/iceberg/function/iceberg_functions.hpp"
#include "iresearch/iceberg/common/iceberg_utils.hpp"
#include "iresearch/iceberg/catalog/rest/api/catalog_api.hpp"
#include "iresearch/iceberg/catalog/rest/api/catalog_utils.hpp"
#include "iresearch/iceberg/catalog/rest/api/url_utils.hpp"
#include "iresearch/iceberg/catalog/rest/iceberg_catalog.hpp"
#include "iresearch/iceberg/catalog/rest/catalog_entry/schema/iceberg_schema_entry.hpp"
#include "iresearch/iceberg/rest_catalog/objects/list.hpp"
#include "iresearch/iceberg/rest_catalog/objects/load_view_result.hpp"
#include "iresearch/common/json_document.hpp"
#include "iresearch/common/vector/string_vector.hpp"
#include "iresearch/common/vector/list_vector.hpp"
#include "iresearch/common/vector/map_vector.hpp"

namespace duckdb {

//! Table function `iceberg_view_metadata('catalog.schema.view')` — returns the raw result of a
//! LoadView REST call, mirroring `iceberg_load_table_response` for tables. Useful for discovering
//! views on a REST catalog, including views written in a SQL dialect DuckDB can't parse.
struct IcebergViewMetadataBindData : public TableFunctionData {
	IcebergCatalog &ic_catalog;
	IcebergSchemaEntry &ic_schema;
	std::string view_name;

	IcebergViewMetadataBindData(IcebergCatalog &ic_catalog, IcebergSchemaEntry &ic_schema, std::string view_name)
	    : ic_catalog(ic_catalog), ic_schema(ic_schema), view_name(std::move(view_name)) {
	}
};

struct IcebergViewMetadataGlobalState : public GlobalTableFunctionState {
	bool done = false;

	static std::unique_ptr<GlobalTableFunctionState> Init(ClientContext &context, TableFunctionInitInput &input) {
		return std::make_unique<IcebergViewMetadataGlobalState>();
	}
};

static irs::http::Response MakeRequest(ClientContext &context, const IcebergViewMetadataBindData &bind_data) {
	auto &ic_catalog = bind_data.ic_catalog;
	auto &ic_schema = bind_data.ic_schema;

	auto url_builder = ic_catalog.GetBaseUrl();
	url_builder.AddPrefixComponents(ic_catalog.prefix);
	url_builder.AddPathComponent(IRCPathComponent::RegularComponent("namespaces"));
	url_builder.AddPathComponent(
	    IRCPathComponent::NamespaceComponent(ic_schema.namespace_items, ic_catalog.namespace_separator));
	url_builder.AddPathComponent(IRCPathComponent::RegularComponent("views"));
	url_builder.AddPathComponent(IRCPathComponent::RegularComponent(bind_data.view_name));

	irs::http::HeaderMap headers;
	irs::http::Response response =
	    ic_catalog.auth_handler->Request(irs::http::Method::Get, context, url_builder, headers);
	if (!response.Success()) {
		THROW_SQL_ERROR(ERR_CODE(irs::pg::ErrcodeForHttpStatus(response.status)),
		                ERR_MSG("GET request to '", url_builder.GetURLEncoded(), "' failed with status ",
		                        magic_enum::enum_name(ToHTTPStatusCode(response.status)), ": ", response.body));
	}
	return response;
}

static std::unique_ptr<FunctionData> IcebergViewMetadataBind(ClientContext &context, TableFunctionBindInput &input,
                                                        std::vector<LogicalType> &return_types, std::vector<Identifier> &names) {
	auto input_string = input.inputs[0].ToString();
	auto qualified_name = QualifiedName::ParseComponents(input_string);

	if (qualified_name.size() != 3) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_NAME),
		                ERR_MSG("Expected fully qualified view name (catalog.schema.view), got: ", input_string));
	}

	EntryLookupInfo view_lookup(CatalogType::VIEW_ENTRY,
	                            QualifiedName(qualified_name[0], qualified_name[1], qualified_name[2]));
	CatalogEntryRetriever own_retriever(context);
	auto &retriever = input.binder ? input.binder->EntryRetriever() : own_retriever;
	auto catalog_entry = retriever.GetEntry(AclMode::NoRights, view_lookup, OnEntryNotFound::THROW_EXCEPTION);

	if (catalog_entry->type != CatalogType::VIEW_ENTRY) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE), ERR_MSG("'", input_string, "' is not a view"));
	}
	auto &view_entry = catalog_entry->Cast<ViewCatalogEntry>();
	auto &view_catalog = view_entry.ParentCatalog();
	if (view_catalog.GetCatalogType() != "iceberg") {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
		                ERR_MSG("View '", input_string, "' is not in an Iceberg REST catalog"));
	}

	auto &ic_catalog = view_catalog.Cast<IcebergCatalog>();
	auto &ic_schema = view_entry.ParentSchema(context).Cast<IcebergSchemaEntry>();

	auto ret = std::make_unique<IcebergViewMetadataBindData>(ic_catalog, ic_schema, qualified_name[2].GetIdentifierName());

	// metadata_location
	names.push_back("metadata_location");
	return_types.push_back(LogicalType::VARCHAR);

	// metadata (JSON -> VARIANT)
	names.push_back("metadata");
	return_types.push_back(LogicalType::VARIANT());

	// config
	names.push_back("config");
	return_types.push_back(LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR));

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

static void IcebergViewMetadataFunction(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	auto &bind_data = data.bind_data->Cast<IcebergViewMetadataBindData>();
	auto &global_state = data.global_state->Cast<IcebergViewMetadataGlobalState>();

	if (global_state.done) {
		return;
	}
	global_state.done = true;

	auto response = MakeRequest(context, bind_data);

	// Parse the response as JSON
	auto doc = ICUtils::APIResultToDoc(response.body);
	auto root = doc->GetRoot();

	auto load_result = rest_api_objects::LoadViewResult::FromJSON(root);

	output.SetChildCardinality(1);

	// metadata_location
	auto &metadata_location_vector = output.data[0];
	FlatVector::GetDataMutable<string_t>(metadata_location_vector)[0] =
	    StringVector::AddString(metadata_location_vector, load_result.metadata_location);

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

	// request_url
	auto &request_endpoint_vector = output.data[3];
	FlatVector::GetDataMutable<string_t>(request_endpoint_vector)[0] =
	    StringVector::AddString(request_endpoint_vector, response.url);
}

TableFunctionSet IcebergFunctions::GetIcebergViewMetadataFunction() {
	TableFunctionSet function_set("iceberg_view_metadata");

	auto fun = TableFunction({LogicalType::VARCHAR}, IcebergViewMetadataFunction, IcebergViewMetadataBind,
	                         IcebergViewMetadataGlobalState::Init);
	function_set.AddFunction(fun);

	return function_set;
}

} // namespace duckdb
