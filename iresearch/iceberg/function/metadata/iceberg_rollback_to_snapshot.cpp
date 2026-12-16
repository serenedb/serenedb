#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/file_system.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/function/table_function.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/parser/qualified_name.hpp"

#include "iresearch/iceberg/catalog/rest/catalog_entry/table/iceberg_table.hpp"
#include "iresearch/iceberg/catalog/rest/catalog_entry/table/iceberg_table_schema_version.hpp"
#include "iresearch/iceberg/catalog/rest/transaction/iceberg_transaction.hpp"
#include "iresearch/iceberg/catalog/rest/transaction/iceberg_transaction_data.hpp"
#include "iresearch/iceberg/common/iceberg_utils.hpp"
#include "iresearch/iceberg/core/metadata/iceberg_table_metadata.hpp"
#include "iresearch/iceberg/function/iceberg_functions.hpp"

namespace duckdb {

namespace {

struct IcebergRollbackToSnapshotBindData : public TableFunctionData {
	optional_ptr<IcebergTableSchemaVersion> iceberg_table;
	int64_t snapshot_id = 0;
};

struct IcebergRollbackToSnapshotGlobalState : public GlobalTableFunctionState {
	static std::unique_ptr<GlobalTableFunctionState> Init(ClientContext &, TableFunctionInitInput &) {
		return std::make_unique<IcebergRollbackToSnapshotGlobalState>();
	}

	bool finished = false;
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

static void VerifyInputIsNotAFile(ClientContext &context, std::string &input_string) {
	auto qualified_name = QualifiedName::ParseComponents(input_string);
	if (qualified_name.size() == 1) {
		auto &fs = FileSystem::GetFileSystem(context);
		if (fs.DirectoryExists(input_string) || fs.FileExists(input_string)) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
			                ERR_MSG("Cannot call iceberg_rollback_to_snapshot() on a file/directory"));
		}
	}
}

static std::unique_ptr<FunctionData> IcebergRollbackToSnapshotBind(ClientContext &context, TableFunctionBindInput &input,
                                                              std::vector<LogicalType> &return_types,
                                                              std::vector<Identifier> &names) {
	auto ret = std::make_unique<IcebergRollbackToSnapshotBindData>();

	if (input.inputs[1].IsNull()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
		                ERR_MSG("iceberg_rollback_to_snapshot: snapshot_id cannot be NULL"));
	}

	auto input_string = input.inputs[0].ToString();
	VerifyInputIsNotAFile(context, input_string);
	auto parts = QualifiedName::ParseComponents(input_string);
	if (parts.size() != 3) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_NAME),
		                ERR_MSG("iceberg_rollback_to_snapshot: table identifier must be 'catalog.schema.table', got '",
		                        input_string, "'"));
	}
	for (auto &part : parts) {
		if (part.empty()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_NAME),
			                ERR_MSG("iceberg_rollback_to_snapshot: table identifier '", input_string,
			                        "' has an empty component"));
		}
	}

	CatalogEntryRetriever own_retriever(context);
	auto &retriever = input.binder ? input.binder->EntryRetriever() : own_retriever;
	auto iceberg_table = IcebergUtils::GetTableEntry(retriever, input_string, AclMode::Own);
	if (!CheckTableIsIcebergTable(iceberg_table)) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
		                ERR_MSG("Cannot call iceberg_rollback_to_snapshot on non-iceberg table"));
	}
	ret->iceberg_table = iceberg_table->Cast<IcebergTableSchemaVersion>();
	// Accept BIGINT / UBIGINT from iceberg_snapshots without overflowing signed range unexpectedly.
	auto snapshot_value = input.inputs[1].DefaultCastAs(LogicalType::BIGINT);
	ret->snapshot_id = snapshot_value.GetValue<int64_t>();

	if (input.binder) {
		DatabaseModificationType modification;
		modification |= DatabaseModificationType::ALTER_TABLE;
		input.binder->GetStatementProperties().RegisterDBModify(iceberg_table->ParentCatalog(), context, modification);
	}

	return_types.push_back(LogicalType::BIGINT);
	return_types.push_back(LogicalType::BIGINT);
	names.emplace_back("previous_snapshot_id");
	names.emplace_back("current_snapshot_id");
	return std::move(ret);
}

static void IcebergRollbackToSnapshotFunction(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	auto &bind_data = data.bind_data->Cast<IcebergRollbackToSnapshotBindData>();
	auto &global_state = data.global_state->Cast<IcebergRollbackToSnapshotGlobalState>();

	if (!bind_data.iceberg_table || global_state.finished) {
		output.SetChildCardinality(0);
		return;
	}

	auto iceberg_table = bind_data.iceberg_table;
	auto &table_info = iceberg_table->table_info;
	auto previous_snapshot = table_info.table_metadata.GetLatestSnapshot();
	int64_t previous_snapshot_id = 0;
	if (previous_snapshot && previous_snapshot->snapshot_id) {
		previous_snapshot_id = *previous_snapshot->snapshot_id;
	}

	auto &iceberg_transaction = IcebergTransaction::Get(context, iceberg_table->catalog);
	ApplyTableUpdate(table_info, iceberg_transaction, [&](IcebergTable &tbl) {
		auto &transaction_data = tbl.GetOrCreateTransactionData(iceberg_transaction);
		transaction_data.TableRollbackToSnapshot(bind_data.snapshot_id);
	});

	FlatVector::GetDataMutable<int64_t>(output.data[0])[0] = previous_snapshot_id;
	FlatVector::GetDataMutable<int64_t>(output.data[1])[0] = bind_data.snapshot_id;
	output.SetChildCardinality(1);
	global_state.finished = true;
}

} // namespace

TableFunctionSet IcebergFunctions::GetIcebergRollbackToSnapshotFunction() {
	TableFunctionSet function_set("iceberg_rollback_to_snapshot");
	auto fun = TableFunction(FunctionSignature()
	                             .AddPositionalOnly("table_name", LogicalType::VARCHAR)
	                             .AddPositionalOnly("snapshot_id", LogicalType::BIGINT),
	                         IcebergRollbackToSnapshotFunction, IcebergRollbackToSnapshotBind,
	                         IcebergRollbackToSnapshotGlobalState::Init);
	function_set.AddFunction(fun);
	// iceberg_snapshots exposes snapshot_id as UBIGINT; accept that without requiring a cast.
	fun = TableFunction(FunctionSignature()
	                        .AddPositionalOnly("table_name", LogicalType::VARCHAR)
	                        .AddPositionalOnly("snapshot_id", LogicalType::UBIGINT),
	                    IcebergRollbackToSnapshotFunction, IcebergRollbackToSnapshotBind,
	                    IcebergRollbackToSnapshotGlobalState::Init);
	function_set.AddFunction(fun);
	return function_set;
}

} // namespace duckdb
