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

#include <absl/strings/match.h>
#include <string>

namespace duckdb {

struct SetIcebergTablePropertiesBindData : public TableFunctionData {
	optional_ptr<IcebergTableSchemaVersion> iceberg_table;
	case_insensitive_map_t<std::string> properties;
	std::vector<std::string> remove_properties;
};

struct SetIcebergTablePropertiesGlobalTableFunctionState : public GlobalTableFunctionState {
public:
	SetIcebergTablePropertiesGlobalTableFunctionState() {};

	static std::unique_ptr<GlobalTableFunctionState> Init(ClientContext &context, TableFunctionInitInput &input) {
		return std::make_unique<SetIcebergTablePropertiesGlobalTableFunctionState>();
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

static bool CheckTableIsIcebergTable(optional_ptr<CatalogEntry> entry) {
	auto &catalog_entry = entry->Cast<InCatalogEntry>();
	auto &catalog = catalog_entry.catalog;
	if (catalog.GetCatalogType() != "iceberg") {
		return false;
	}
	if (entry->type != CatalogType::TABLE_ENTRY) {
		return false;
	}
	return true;
}

static void VerifyInputIsNotAFile(ClientContext &context, std::string &input_string, std::string function_name) {
	auto qualified_name = QualifiedName::ParseComponents(input_string);
	if (qualified_name.size() == 1) {
		auto &fs = FileSystem::GetFileSystem(context);
		if (fs.DirectoryExists(input_string) || fs.FileExists(input_string)) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
			                ERR_MSG("Cannot call ", function_name, "() on a file/directory"));
		}
	}
}

//! Iceberg derives these from table state; stored as plain properties they are wrong or misleading for other engines
static const case_insensitive_set_t RESERVED_TABLE_PROPERTIES = {
    "format-version",           "uuid",
    "snapshot-count",           "current-snapshot-id",
    "current-snapshot-summary", "current-snapshot-timestamp-ms",
    "current-schema",           "default-partition-spec",
    "default-sort-order"};

static void VerifyNotReservedProperty(const std::string &key, const std::string &function_name) {
	if (RESERVED_TABLE_PROPERTIES.find(key) == RESERVED_TABLE_PROPERTIES.end()) {
		return;
	}
	if (absl::EqualsIgnoreCase(key, "format-version")) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("Cannot change 'format-version' with ", function_name,
		                        "(), use ALTER TABLE ... SET ('format-version' = ...) to upgrade the table"));
	}
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_RESERVED_NAME),
	                ERR_MSG("'", key, "' is a reserved Iceberg table property and can't be changed with ", function_name,
	                        "()"));
}

static std::unique_ptr<FunctionData> SetIcebergTablePropertiesBind(ClientContext &context, TableFunctionBindInput &input,
                                                              std::vector<LogicalType> &return_types,
                                                              std::vector<Identifier> &names) {
	// return a TableRef that contains the scans for the
	auto ret = std::make_unique<SetIcebergTablePropertiesBindData>();

	auto input_string = input.inputs[0].ToString();
	VerifyInputIsNotAFile(context, input_string, "set_iceberg_table_properties");
	CatalogEntryRetriever own_retriever(context);
	auto &retriever = input.binder ? input.binder->EntryRetriever() : own_retriever;
	auto iceberg_table = IcebergUtils::GetTableEntry(retriever, input_string, AclMode::Own);
	if (!CheckTableIsIcebergTable(iceberg_table)) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE), ERR_MSG("Cannot call set_iceberg_table_properties on non-iceberg table"));
	}
	ret->iceberg_table = iceberg_table->Cast<IcebergTableSchemaVersion>();
	// This mutates the catalog: declare the modification so the statement is treated as a write (e.g. so it
	// is rejected against a read-only transaction, and so catalog-version tracking observes the change).
	if (input.binder) {
		DatabaseModificationType modification;
		modification |= DatabaseModificationType::ALTER_TABLE;
		input.binder->GetStatementProperties().RegisterDBModify(iceberg_table->ParentCatalog(), context, modification);
	}
	auto map = Value(input.inputs[1]).DefaultCastAs(LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR));

	auto &map_children = MapValue::GetChildren(map);
	for (idx_t col_idx = 0; col_idx < map_children.size(); col_idx++) {
		auto &struct_children = StructValue::GetChildren(map_children[col_idx]);
		auto &key = StringValue::Get(struct_children[0]);
		auto &val = StringValue::Get(struct_children[1]);
		VerifyNotReservedProperty(key, "set_iceberg_table_properties");
		ret->properties.emplace(key, val);
	}

	return_types.insert(return_types.end(), LogicalType::BIGINT);
	names.emplace_back("Success");
	return std::move(ret);
}

static std::unique_ptr<FunctionData> RemoveIcebergTablePropertiesBind(ClientContext &context, TableFunctionBindInput &input,
                                                                 std::vector<LogicalType> &return_types,
                                                                 std::vector<Identifier> &names) {
	// return a TableRef that contains the scans for the
	auto ret = std::make_unique<SetIcebergTablePropertiesBindData>();
	auto input_string = input.inputs[0].ToString();
	VerifyInputIsNotAFile(context, input_string, "remove_iceberg_table_properties");
	CatalogEntryRetriever own_retriever(context);
	auto &retriever = input.binder ? input.binder->EntryRetriever() : own_retriever;
	auto iceberg_table = IcebergUtils::GetTableEntry(retriever, input_string, AclMode::Own);
	if (!CheckTableIsIcebergTable(iceberg_table)) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE), ERR_MSG("Cannot call set_iceberg_table_properties on non-iceberg table"));
	}
	ret->iceberg_table = iceberg_table->Cast<IcebergTableSchemaVersion>();
	// This mutates the catalog: declare the modification so the statement is treated as a write (e.g. so it
	// is rejected against a read-only transaction, and so catalog-version tracking observes the change).
	if (input.binder) {
		DatabaseModificationType modification;
		modification |= DatabaseModificationType::ALTER_TABLE;
		input.binder->GetStatementProperties().RegisterDBModify(iceberg_table->ParentCatalog(), context, modification);
	}

	auto &remove_values = input.inputs[1];
	auto &list_children = ListValue::GetChildren(remove_values);
	for (idx_t col_idx = 0; col_idx < list_children.size(); col_idx++) {
		auto &remove_property = StringValue::Get(list_children[col_idx]);
		VerifyNotReservedProperty(remove_property, "remove_iceberg_table_properties");
		ret->remove_properties.push_back(remove_property);
	}

	return_types.insert(return_types.end(), LogicalType::BIGINT);
	names.emplace_back("Success");
	return std::move(ret);
}

static std::unique_ptr<FunctionData> GetIcebergTablePropertiesBind(ClientContext &context, TableFunctionBindInput &input,
                                                              std::vector<LogicalType> &return_types,
                                                              std::vector<Identifier> &names) {
	// return a TableRef that contains the scans for the
	auto ret = std::make_unique<SetIcebergTablePropertiesBindData>();
	auto input_string = input.inputs[0].ToString();
	VerifyInputIsNotAFile(context, input_string, "iceberg_table_properties");
	CatalogEntryRetriever own_retriever(context);
	auto &retriever = input.binder ? input.binder->EntryRetriever() : own_retriever;
	auto iceberg_table = IcebergUtils::GetTableEntry(retriever, input_string);
	if (!CheckTableIsIcebergTable(iceberg_table)) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE), ERR_MSG("Cannot call set_iceberg_table_properties on non-iceberg table"));
	}
	ret->iceberg_table = iceberg_table->Cast<IcebergTableSchemaVersion>();

	return_types.insert(return_types.end(), LogicalType::VARCHAR);
	return_types.insert(return_types.end(), LogicalType::VARCHAR);
	names.emplace_back("key");
	names.emplace_back("value");
	return std::move(ret);
}

static void AddString(Vector &vec, idx_t index, string_t &&str) {
	FlatVector::GetDataMutable<string_t>(vec)[index] = StringVector::AddString(vec, std::move(str));
}

static void SetIcebergTablePropertiesFunction(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	auto &bind_data = data.bind_data->Cast<SetIcebergTablePropertiesBindData>();
	auto &global_state = data.global_state->Cast<SetIcebergTablePropertiesGlobalTableFunctionState>();

	if (!bind_data.iceberg_table) {
		//! Table is empty
		return;
	}
	if (global_state.properties_set) {
		output.SetChildCardinality(0);
		return;
	}

	auto iceberg_table = bind_data.iceberg_table;
	auto &table_info = iceberg_table->table_info;

	auto &iceberg_transaction = IcebergTransaction::Get(context, iceberg_table->catalog);
	ApplyTableUpdate(table_info, iceberg_transaction, [&](IcebergTable &tbl) {
		auto &transaction_data = tbl.GetOrCreateTransactionData(iceberg_transaction);
		transaction_data.TableSetProperties(bind_data.properties);
	});

	auto schema = iceberg_table->ParentSchemaName();
	auto table_name = iceberg_table->name;
	global_state.properties_set = true;
	// set success output, failure happens during transaction commit.
	FlatVector::GetDataMutable<int64_t>(output.data[0])[0] = bind_data.properties.size();
	output.SetChildCardinality(1);
}

static void RemoveIcebergTablePropertiesFunction(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	auto &bind_data = data.bind_data->Cast<SetIcebergTablePropertiesBindData>();
	auto &global_state = data.global_state->Cast<SetIcebergTablePropertiesGlobalTableFunctionState>();

	if (!bind_data.iceberg_table) {
		//! Table is empty
		return;
	}
	if (global_state.properties_removed) {
		output.SetChildCardinality(0);
		return;
	}

	auto iceberg_table = bind_data.iceberg_table;
	auto &table_info = iceberg_table->table_info;
	auto &iceberg_transaction = IcebergTransaction::Get(context, iceberg_table->catalog);
	ApplyTableUpdate(table_info, iceberg_transaction, [&](IcebergTable &tbl) {
		auto &transaction_data = tbl.GetOrCreateTransactionData(iceberg_transaction);
		transaction_data.TableRemoveProperties(bind_data.remove_properties);
	});

	auto schema = iceberg_table->ParentSchemaName();
	auto table_name = iceberg_table->name;
	global_state.properties_removed = true;
	// set success output, failure happens during transaction commit.
	FlatVector::GetDataMutable<int64_t>(output.data[0])[0] = table_info.table_metadata.table_properties.size();
	output.SetChildCardinality(1);
}

static void GetIcebergTablePropertiesFunction(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	auto &bind_data = data.bind_data->Cast<SetIcebergTablePropertiesBindData>();
	auto &global_state = data.global_state->Cast<SetIcebergTablePropertiesGlobalTableFunctionState>();

	if (!bind_data.iceberg_table) {
		//! Table is empty
		return;
	}
	auto iceberg_table = bind_data.iceberg_table;

	auto &iceberg_transaction = IcebergTransaction::Get(context, iceberg_table->catalog);
	auto table_key = iceberg_table->table_info.GetTableKey();
	auto table_txn_state = iceberg_transaction.GetLatestTableState(table_key);
	const IcebergTable &txn_table_info = table_txn_state ? table_txn_state->GetInfo() : iceberg_table->table_info;

	const auto &properties = txn_table_info.table_metadata.GetTableProperties();
	if (properties.empty()) {
		output.SetChildCardinality(0);
		return;
	}
	if (!global_state.all_properties_initialized) {
		for (auto &property : properties) {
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

TableFunctionSet IcebergFunctions::SetIcebergTablePropertiesFunctions() {
	TableFunctionSet function_set("set_iceberg_table_properties");

	auto fun = TableFunction(FunctionSignature()
	                             .AddPositionalOnly("table_name", LogicalType::VARCHAR)
	                             .AddPositionalOnly("properties", LogicalType::ANY),
	                         SetIcebergTablePropertiesFunction, SetIcebergTablePropertiesBind,
	                         SetIcebergTablePropertiesGlobalTableFunctionState::Init);
	function_set.AddFunction(fun);

	return function_set;
}

TableFunctionSet IcebergFunctions::RemoveIcebergTablePropertiesFunctions() {
	TableFunctionSet function_set("remove_iceberg_table_properties");

	auto fun = TableFunction(FunctionSignature()
	                             .AddPositionalOnly("table_name", LogicalType::VARCHAR)
	                             .AddPositionalOnly("property_names", LogicalType::LIST(LogicalType::VARCHAR)),
	                         RemoveIcebergTablePropertiesFunction, RemoveIcebergTablePropertiesBind,
	                         SetIcebergTablePropertiesGlobalTableFunctionState::Init);
	function_set.AddFunction(fun);

	return function_set;
}

TableFunctionSet IcebergFunctions::GetIcebergTablePropertiesFunctions() {
	TableFunctionSet function_set("iceberg_table_properties");

	auto fun = TableFunction(FunctionSignature().AddPositionalOnly("table_name", LogicalType::VARCHAR),
	                         GetIcebergTablePropertiesFunction, GetIcebergTablePropertiesBind,
	                         SetIcebergTablePropertiesGlobalTableFunctionState::Init);
	function_set.AddFunction(fun);

	return function_set;
}

} // namespace duckdb
