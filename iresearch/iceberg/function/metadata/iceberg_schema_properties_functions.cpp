#include "iresearch/iceberg/catalog/rest/catalog_entry/schema/iceberg_schema_entry.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "iresearch/parser/tableref/joinref.hpp"
#include "iresearch/parser/tableref/table_function_ref.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/common/file_system.hpp"
#include "iresearch/main/client_context.hpp"

#include "iresearch/iceberg/function/iceberg_functions.hpp"
#include "iresearch/iceberg/common/iceberg_utils.hpp"
#include "iresearch/iceberg/catalog/rest/catalog_entry/table/iceberg_table_schema_version.hpp"
#include "iresearch/iceberg/catalog/rest/catalog_entry/table/iceberg_table.hpp"
#include "iresearch/iceberg/catalog/rest/iceberg_catalog.hpp"
#include "iresearch/iceberg/catalog/rest/transaction/iceberg_transaction_data.hpp"
#include "iresearch/iceberg/catalog/rest/transaction/iceberg_transaction.hpp"
#include "iresearch/iceberg/core/metadata/iceberg_table_metadata.hpp"

#include <string>

namespace duckdb {

struct IcebergSchemaPropertiesBindData : public TableFunctionData {
	optional_ptr<IcebergSchemaEntry> iceberg_schema;
	case_insensitive_map_t<std::string> properties;
	std::set<std::string> remove_properties;
};

struct IcebergSchemaPropertiesGlobalTableFunctionState : public GlobalTableFunctionState {
public:
	IcebergSchemaPropertiesGlobalTableFunctionState() {};

	static std::unique_ptr<GlobalTableFunctionState> Init(ClientContext &context, TableFunctionInitInput &input) {
		return std::make_unique<IcebergSchemaPropertiesGlobalTableFunctionState>();
	}

	idx_t property_count = 0;
	// FIXME: this is probably super dumb, but since properties are just string->string, we will keep them in
	// memory like this for now.
	// need to keep the properties ordered when returning them in case there are 2048+
	// that way we don't duplicate certain properties
	std::vector<std::pair<std::string, std::string>> all_properties;
	bool all_properties_initialized = false;
	bool properties_set = false;
	bool properties_removed = false;
};

static bool CheckEntryIsIcebergSchema(optional_ptr<SchemaCatalogEntry> entry) {
	auto &catalog_entry = entry->Cast<InCatalogEntry>();
	auto &catalog = catalog_entry.catalog;
	if (catalog.GetCatalogType() != "iceberg") {
		return false;
	}
	if (entry->type != CatalogType::SCHEMA_ENTRY) {
		return false;
	}
	return true;
}

static std::unique_ptr<FunctionData> SetIcebergSchemaPropertiesBind(ClientContext &context, TableFunctionBindInput &input,
                                                               std::vector<LogicalType> &return_types,
                                                               std::vector<Identifier> &names) {
	auto ret = std::make_unique<IcebergSchemaPropertiesBindData>();

	auto input_string = input.inputs[0].ToString();
	CatalogEntryRetriever own_retriever(context);
	auto &retriever = input.binder ? input.binder->EntryRetriever() : own_retriever;
	auto iceberg_schema = IcebergUtils::GetSchemaEntry(retriever, input_string, AclMode::Own);
	if (!CheckEntryIsIcebergSchema(iceberg_schema)) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
		                ERR_MSG("Cannot call set_iceberg_schema_properties on non-iceberg schema"));
	}
	ret->iceberg_schema = iceberg_schema->Cast<IcebergSchemaEntry>();
	// This mutates the catalog: declare the modification so the statement is treated as a write (e.g. so it
	// is rejected against a read-only transaction, and so catalog-version tracking observes the change).
	if (input.binder) {
		DatabaseModificationType modification;
		modification |= DatabaseModificationType::ALTER_TABLE;
		input.binder->GetStatementProperties().RegisterDBModify(iceberg_schema->ParentCatalog(), context, modification);
	}
	auto map = Value(input.inputs[1]).DefaultCastAs(LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR));

	auto &map_children = MapValue::GetChildren(map);
	for (idx_t col_idx = 0; col_idx < map_children.size(); col_idx++) {
		auto &struct_children = StructValue::GetChildren(map_children[col_idx]);
		auto &key = StringValue::Get(struct_children[0]);
		auto &val = StringValue::Get(struct_children[1]);
		ret->properties.emplace(key, val);
	}

	return_types.insert(return_types.end(), LogicalType::BIGINT);
	names.emplace_back("Success");
	return std::move(ret);
}

static std::unique_ptr<FunctionData> RemoveIcebergSchemaPropertiesBind(ClientContext &context, TableFunctionBindInput &input,
                                                                  std::vector<LogicalType> &return_types,
                                                                  std::vector<Identifier> &names) {
	auto ret = std::make_unique<IcebergSchemaPropertiesBindData>();
	auto input_string = input.inputs[0].ToString();
	CatalogEntryRetriever own_retriever(context);
	auto &retriever = input.binder ? input.binder->EntryRetriever() : own_retriever;
	auto iceberg_schema = IcebergUtils::GetSchemaEntry(retriever, input_string, AclMode::Own);
	if (!CheckEntryIsIcebergSchema(iceberg_schema)) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
		                ERR_MSG("Cannot call remove_iceberg_schema_properties on non-iceberg schema"));
	}
	ret->iceberg_schema = iceberg_schema->Cast<IcebergSchemaEntry>();
	// This mutates the catalog: declare the modification so the statement is treated as a write (e.g. so it
	// is rejected against a read-only transaction, and so catalog-version tracking observes the change).
	if (input.binder) {
		DatabaseModificationType modification;
		modification |= DatabaseModificationType::ALTER_TABLE;
		input.binder->GetStatementProperties().RegisterDBModify(iceberg_schema->ParentCatalog(), context, modification);
	}

	auto &remove_values = input.inputs[1];
	auto &list_children = ListValue::GetChildren(remove_values);
	for (idx_t col_idx = 0; col_idx < list_children.size(); col_idx++) {
		auto &remove_property = StringValue::Get(list_children[0]);
		ret->remove_properties.insert(remove_property);
	}

	return_types.insert(return_types.end(), LogicalType::BIGINT);
	names.emplace_back("Success");
	return std::move(ret);
}

static std::unique_ptr<FunctionData> GetIcebergSchemaPropertiesBind(ClientContext &context, TableFunctionBindInput &input,
                                                               std::vector<LogicalType> &return_types,
                                                               std::vector<Identifier> &names) {
	auto ret = std::make_unique<IcebergSchemaPropertiesBindData>();
	auto input_string = input.inputs[0].ToString();
	CatalogEntryRetriever own_retriever(context);
	auto &retriever = input.binder ? input.binder->EntryRetriever() : own_retriever;
	auto iceberg_schema = IcebergUtils::GetSchemaEntry(retriever, input_string);
	if (!CheckEntryIsIcebergSchema(iceberg_schema)) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
		                ERR_MSG("Cannot call get_iceberg_schema_properties on non-iceberg schema"));
	}
	ret->iceberg_schema = iceberg_schema->Cast<IcebergSchemaEntry>();

	return_types.insert(return_types.end(), LogicalType::VARCHAR);
	return_types.insert(return_types.end(), LogicalType::VARCHAR);
	names.emplace_back("key");
	names.emplace_back("value");
	return std::move(ret);
}

static void AddString(Vector &vec, idx_t index, string_t &&str) {
	FlatVector::GetDataMutable<string_t>(vec)[index] = StringVector::AddString(vec, std::move(str));
}

static void SetIcebergSchemaPropertiesFunction(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	auto &bind_data = data.bind_data->Cast<IcebergSchemaPropertiesBindData>();
	auto &global_state = data.global_state->Cast<IcebergSchemaPropertiesGlobalTableFunctionState>();

	if (!bind_data.iceberg_schema) {
		return;
	}
	if (global_state.properties_set) {
		output.SetChildCardinality(0);
		return;
	}

	auto iceberg_schema = bind_data.iceberg_schema;
	iceberg_schema->LoadProperties(context);

	// reflect changes to IcebergSchemaEntry
	for (auto property : bind_data.properties) {
		iceberg_schema->schema_info.properties[property.first] = property.second;
	}

	// populate removals to be sent to IRC API
	auto &iceberg_transaction = IcebergTransaction::Get(context, iceberg_schema->catalog);
	auto schema_key = iceberg_schema->GetSchemaKey();
	if (iceberg_transaction.schema_property_updates.find(schema_key) ==
	    iceberg_transaction.schema_property_updates.end()) {
		// not present, create one
		auto properties = SchemaPropertyUpdates();
		properties.updates = bind_data.properties;
		iceberg_transaction.schema_property_updates[schema_key] = std::move(properties);
	} else {
		auto &schema_property_updates = iceberg_transaction.schema_property_updates[schema_key];
		auto &removals = schema_property_updates.removals;
		auto &updates = schema_property_updates.updates;
		for (auto &property : bind_data.properties) {
			if (removals.find(property.first) != removals.end()) {
				removals.erase(property.first);
			}
			updates[property.first] = property.second;
		}
	}

	global_state.properties_set = true;
	// set success output, failure happens during transaction commit.
	FlatVector::GetDataMutable<int64_t>(output.data[0])[0] = iceberg_schema->schema_info.properties.size();
	output.SetChildCardinality(1);
}

static void RemoveIcebergSchemaPropertiesFunction(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	auto &bind_data = data.bind_data->Cast<IcebergSchemaPropertiesBindData>();
	auto &global_state = data.global_state->Cast<IcebergSchemaPropertiesGlobalTableFunctionState>();

	if (!bind_data.iceberg_schema) {
		return;
	}
	if (global_state.properties_removed) {
		output.SetChildCardinality(0);
		return;
	}

	auto iceberg_schema = bind_data.iceberg_schema;
	iceberg_schema->LoadProperties(context);

	auto schema_key = iceberg_schema->GetSchemaKey();

	// reflect changes to IcebergSchemaEntry
	for (auto property_to_remove : bind_data.remove_properties) {
		iceberg_schema->schema_info.properties.erase(property_to_remove);
	}

	// populate removals to be sent to IRC API
	auto &iceberg_transaction = IcebergTransaction::Get(context, iceberg_schema->catalog);
	if (iceberg_transaction.schema_property_updates.find(schema_key) ==
	    iceberg_transaction.schema_property_updates.end()) {
		// not present, create one
		auto properties = SchemaPropertyUpdates();
		properties.removals = bind_data.remove_properties;
		iceberg_transaction.schema_property_updates[schema_key] = properties;

	} else {
		auto &schema_property_updates = iceberg_transaction.schema_property_updates[schema_key];
		auto &removals = schema_property_updates.removals;
		auto &updates = schema_property_updates.updates;

		for (auto &property_to_remove : bind_data.remove_properties) {
			if (updates.find(property_to_remove) != updates.end()) {
				updates.erase(property_to_remove);
			}
			removals.insert(property_to_remove);
		}
	}

	global_state.properties_removed = true;
	// set success output, failure happens during transaction commit.
	FlatVector::GetDataMutable<int64_t>(output.data[0])[0] = iceberg_schema->schema_info.properties.size();
	output.SetChildCardinality(1);
}

static void GetIcebergSchemaPropertiesFunction(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	auto &bind_data = data.bind_data->Cast<IcebergSchemaPropertiesBindData>();
	auto &global_state = data.global_state->Cast<IcebergSchemaPropertiesGlobalTableFunctionState>();

	if (!bind_data.iceberg_schema) {
		return;
	}
	auto iceberg_schema = bind_data.iceberg_schema;
	iceberg_schema->LoadProperties(context);

	auto schema_key = iceberg_schema->GetSchemaKey();
	auto &schema_properties = iceberg_schema->schema_info.properties;

	if (schema_properties.empty()) {
		output.SetChildCardinality(0);
		return;
	}
	if (!global_state.all_properties_initialized) {
		for (auto &property : schema_properties) {
			global_state.all_properties.push_back(std::make_pair(property.first, property.second));
		}
		global_state.all_properties_initialized = true;
	}
	// if we have already returned all properties.
	if (global_state.property_count >= global_state.all_properties.size()) {
		output.SetChildCardinality(0);
		return;
	}

	idx_t row_number = 0;
	for (idx_t prop_index = global_state.property_count; prop_index < global_state.all_properties.size();
	     ++prop_index) {
		auto &property = global_state.all_properties[prop_index];
		AddString(output.data[0], row_number, string_t(property.first));
		AddString(output.data[1], row_number, string_t(property.second));
		row_number++;
		if (row_number >= STANDARD_VECTOR_SIZE) {
			break;
		}
	}
	global_state.property_count += row_number;
	output.SetChildCardinality(row_number);
}

TableFunctionSet IcebergFunctions::SetIcebergSchemaPropertiesFunctions() {
	TableFunctionSet function_set("set_iceberg_schema_properties");

	auto fun = TableFunction(FunctionSignature()
	                             .AddPositionalOnly("schema_name", LogicalType::VARCHAR)
	                             .AddPositionalOnly("properties", LogicalType::ANY),
	                         SetIcebergSchemaPropertiesFunction, SetIcebergSchemaPropertiesBind,
	                         IcebergSchemaPropertiesGlobalTableFunctionState::Init);
	function_set.AddFunction(fun);

	return function_set;
}

TableFunctionSet IcebergFunctions::RemoveIcebergSchemaPropertiesFunctions() {
	TableFunctionSet function_set("remove_iceberg_schema_properties");

	auto fun = TableFunction(FunctionSignature()
	                             .AddPositionalOnly("schema_name", LogicalType::VARCHAR)
	                             .AddPositionalOnly("property_names", LogicalType::LIST(LogicalType::VARCHAR)),
	                         RemoveIcebergSchemaPropertiesFunction, RemoveIcebergSchemaPropertiesBind,
	                         IcebergSchemaPropertiesGlobalTableFunctionState::Init);
	function_set.AddFunction(fun);

	return function_set;
}

TableFunctionSet IcebergFunctions::GetIcebergSchemaPropertiesFunctions() {
	TableFunctionSet function_set("iceberg_schema_properties");

	auto fun = TableFunction(FunctionSignature().AddPositionalOnly("schema_name", LogicalType::VARCHAR),
	                         GetIcebergSchemaPropertiesFunction, GetIcebergSchemaPropertiesBind,
	                         IcebergSchemaPropertiesGlobalTableFunctionState::Init);
	function_set.AddFunction(fun);

	return function_set;
}

} // namespace duckdb
