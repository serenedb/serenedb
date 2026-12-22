#include "server/remote/iceberg/catalog/table_schema_version.hpp"

#include "iresearch/types/statistics/base.hpp"
#include "iresearch/utils/log/logger.hpp"
#include "server/catalog/table_storage_info.hpp"
#include "server/function/built_in_functions.hpp"
#include "server/database/database.hpp"
#include "server/catalog/secret/manager.hpp"
#include "server/catalog/entry/table_function.hpp"
#include "server/parser/tableref/table_function.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/operator/operator.hpp"
#include "server/planner/operator/get.hpp"
#include "server/formats/multi_file/reader.hpp"
#include "server/planner/tableref/at_clause.hpp"
#include "server/function/named_parameter_map.hpp"

#include "server/remote/iceberg/catalog/catalog.hpp"
#include "server/remote/iceberg/catalog/schema_entry.hpp"
#include "server/remote/iceberg/rest/catalog_api.hpp"
#include "server/remote/iceberg/planning/multi_file_reader.hpp"
#include "server/remote/iceberg/planning/multi_file_reader.hpp"
#include "server/remote/iceberg/authorization/sigv4.hpp"
#include "iresearch/iceberg/rest_catalog/objects/list.hpp"
#include "server/remote/iceberg/catalog/table.hpp"
#include "server/remote/iceberg/default.hpp"
#include "server/remote/iceberg/transaction/transaction.hpp"

namespace duckdb {
class OAuth2Authorization;
constexpr column_t IcebergMultiFileReader::COLUMN_IDENTIFIER_LAST_SEQUENCE_NUMBER;

IcebergTableSchemaVersion::IcebergTableSchemaVersion(IcebergTable &table_info, Catalog &catalog,
                                                     SchemaCatalogEntry &schema, CreateTableInfo &info,
                                                     optional_idx schema_id)
    : TableCatalogEntry(catalog, schema, info), columns(std::move(info.columns)), table_info(table_info),
      schema_id(schema_id) {
	this->internal = false;
}

const ColumnList &IcebergTableSchemaVersion::GetColumns() const {
	return columns;
}

std::unique_ptr<BaseStatistics> IcebergTableSchemaVersion::GetStatistics(ClientContext &context, column_t column_id) {
	return nullptr;
}

void IcebergTableSchemaVersion::PrepareIcebergScanFromEntry(ClientContext &context) const {
	table_info.LoadCredentials(context);
}

TableFunction IcebergTableSchemaVersion::GetScanFunction(ClientContext &context, std::unique_ptr<FunctionData> &bind_data,
                                                         const EntryLookupInfo &lookup) {
	auto iceberg_scan_function_set =
	    Catalog::GetBuiltinEntry<TableFunctionCatalogEntry>(DatabaseInstance::GetDatabase(context), "iceberg_scan");
	if (!iceberg_scan_function_set) {
		throw InvalidInputException("Function with name \"iceberg_scan\" not found!");
	}
	auto iceberg_scan_function =
	    *iceberg_scan_function_set->functions.GetFunctionByArguments(context, {LogicalType::VARCHAR});
	PrepareIcebergScanFromEntry(context);

	if (!schema_id.IsValid()) {
		throw InternalException(
		    "GetScanFunction was called with a dummy IcebergTableSchemaVersion, this should never happen");
	}
	const auto schema_id = this->schema_id.GetIndex();
	const auto &metadata = table_info.table_metadata;
	const auto &iceberg_schema = metadata.GetSchemaFromId(schema_id);

	// The pinned metadata object's current snapshot is the transaction-visible head. Only an explicit AT clause
	// selects a different snapshot.
	auto snapshot_lookup = IcebergSnapshotLookup::FromAtClause(lookup.GetAtClause());

	IcebergSnapshotScanInfo snapshot_info;
	snapshot_info = metadata.GetSnapshot(snapshot_lookup);
	//! Override whatever schema id the lookup resulted in
	//! The schema is preset by the IcebergCatalogEntry and we can not deviate from that
	snapshot_info.schema_id = schema_id;

	auto &fs = FileSystem::GetFileSystem(context);
	auto scan_info =
	    std::make_shared<IcebergScanInfo>(metadata.GetMetadataPath(fs), metadata, snapshot_info, iceberg_schema);
	if (table_info.transaction_data && snapshot_lookup.IsLatest()) {
		scan_info->transaction_data = table_info.transaction_data.get();
	}

	iceberg_scan_function.function_info = scan_info;
	named_argument_map_t param_map;
	std::vector<LogicalType> return_types;
	std::vector<Identifier> names;
	TableFunctionRef empty_ref;

	// Set the S3 path as input to table function
	const auto &storage_location = metadata.location;
	std::vector<Value> inputs = {storage_location};
	BoundTableFunction bound_table_function(iceberg_scan_function);
	TableFunctionBindInput bind_input(inputs, param_map, return_types, names, nullptr, nullptr, bound_table_function,
	                                  empty_ref);
	auto result = iceberg_scan_function.bind(context, bind_input, return_types, names);
	bind_data = std::move(result);
	auto &file_bind_data = bind_data->Cast<MultiFileBindData>();
	file_bind_data.virtual_columns = GetVirtualColumns();
	D_ASSERT(file_bind_data.file_list);
	auto &ic_file_list = file_bind_data.file_list->Cast<IcebergMultiFileList>();
	ic_file_list.SetTable(*this);
	return iceberg_scan_function;
}

TableFunction IcebergTableSchemaVersion::GetScanFunction(ClientContext &context, std::unique_ptr<FunctionData> &bind_data) {
	throw InternalException("IcebergTableSchemaVersion::GetScanFunction called without entry lookup info");
}

virtual_column_map_t IcebergTableSchemaVersion::GetVirtualColumns() const {
	return VirtualColumns(table_info.table_metadata.iceberg_version);
}

virtual_column_map_t IcebergTableSchemaVersion::VirtualColumns(int32_t iceberg_version) {
	virtual_column_map_t result;
	result.emplace(MultiFileReader::COLUMN_IDENTIFIER_FILENAME, TableColumn("filename", LogicalType::VARCHAR));
	result.emplace(MultiFileReader::COLUMN_IDENTIFIER_FILE_INDEX, TableColumn("file_index", LogicalType::UBIGINT));
	result.emplace(MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER,
	               TableColumn("file_row_number", LogicalType::BIGINT));
	//! Row lineage columns only exist for format version >= 3
	if (iceberg_version >= 3) {
		result.emplace(COLUMN_IDENTIFIER_ROW_ID, TableColumn("_row_id", LogicalType::BIGINT));
		result.emplace(IcebergMultiFileReader::COLUMN_IDENTIFIER_LAST_SEQUENCE_NUMBER,
		               TableColumn("_last_updated_sequence_number", LogicalType::BIGINT));
	}
	return result;
}

//! NOTE: IcebergDelete::FindIcebergScan needs to change in tandem with this method
std::vector<column_t> IcebergTableSchemaVersion::GetRowIdColumns() const {
	std::vector<column_t> result;
	auto &table_metadata = table_info.table_metadata;
	if (table_metadata.iceberg_version >= 3) {
		//! Project the _row_id column as part of the row-id-columns
		result.push_back(COLUMN_IDENTIFIER_ROW_ID);
	}

	result.push_back(MultiFileReader::COLUMN_IDENTIFIER_FILENAME);
	result.push_back(MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER);
	return result;
}

LogicalType IcebergTableSchemaVersion::GetExpectedTypeForInsert(const ColumnDefinition &column) const {
	auto type = column.Type();
	if (type.id() == LogicalTypeId::STRUCT) {
		return LogicalType::INVALID;
	}
	return type;
}

std::unique_ptr<Expression>
IcebergTableSchemaVersion::GetDefaultExpressionForColumn(ClientContext &context, const LogicalType &input_type,
                                                         const LogicalType &result_type, ColumnBinding binding,
                                                         const Expression &constant_value) const {
	return IcebergDefaultProjectionResolver::ResolveDefault(context, input_type, result_type, binding, constant_value);
}

TableStorageInfo IcebergTableSchemaVersion::GetStorageInfo(ClientContext &context) {
	TableStorageInfo result;
	// TODO fill info
	return result;
}

std::string_view IcebergTableSchemaVersion::GetStorageLocation() const {
	return table_info.table_metadata.location;
}

} // namespace duckdb
