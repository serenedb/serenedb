#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "iresearch/common/enums/join_type.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/tableref/joinref.hpp"
#include "iresearch/common/enums/joinref_type.hpp"
#include "iresearch/common/enums/tableref_type.hpp"
#include "iresearch/parser/tableref/table_function_ref.hpp"
#include "iresearch/parser/query_node/recursive_cte_node.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/expression/conjunction_expression.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/parser/expression/comparison_expression.hpp"
#include "iresearch/parser/expression/star_expression.hpp"
#include "iresearch/parser/tableref/subqueryref.hpp"
#include "iresearch/parser/tableref/emptytableref.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/planner/operator/logical_comparison_join.hpp"
#include "iresearch/storage/table/row_group_reorderer.hpp"
#include "iresearch/common/file_opener.hpp"
#include "iresearch/common/file_system.hpp"
#include "iresearch/main/extension/extension_loader.hpp"

#include "iresearch/iceberg/common/iceberg_utils.hpp"
#include "iresearch/iceberg/planning/iceberg_multi_file_reader.hpp"
#include "iresearch/iceberg/function/iceberg_functions.hpp"
#include "iresearch/iceberg/catalog/rest/catalog_entry/table/iceberg_table_schema_version.hpp"

#include "iresearch/common/multi_file/multi_file_states.hpp"
#include "iresearch/function/partition_stats.hpp"
#include "iresearch/storage/statistics/numeric_stats.hpp"
#include "iresearch/storage/statistics/string_stats.hpp"
#include "iresearch/iceberg/core/metadata/schema/iceberg_column_definition.hpp"
#include "iresearch/iceberg/core/expression/iceberg_predicate_stats.hpp"
#include "iresearch/iceberg/core/expression/iceberg_value.hpp"

namespace duckdb {

static void AddNamedParameters(TableFunction &fun) {
	fun.GetSignature().ExtendTypedKwargs([&](TypedKwargs &options) {
		options.Add("allow_moved_paths", LogicalType::BOOLEAN)
		    .Add("mode", LogicalType::VARCHAR)
		    .Add("metadata_compression_codec", LogicalType::VARCHAR)
		    .Add("version", LogicalType::ANY)
		    .Add("version_name_format", LogicalType::VARCHAR)
		    .Add("snapshot_from_timestamp", LogicalType::ANY)
		    .Add("snapshot_from_id", LogicalType::UBIGINT);
	});
}

virtual_column_map_t IcebergVirtualColumns(ClientContext &context, optional_ptr<FunctionData> bind_data_p) {
	auto &bind_data = bind_data_p->Cast<MultiFileBindData>();
	auto &file_list = bind_data.file_list->Cast<IcebergMultiFileList>();
	auto result = IcebergTableSchemaVersion::VirtualColumns(file_list.GetScanPlanner().GetMetadata().iceberg_version);
	bind_data.virtual_columns = result;
	return result;
}

static void IcebergScanSerialize(Serializer &serializer, const optional_ptr<FunctionData> bind_data,
                                 const BoundTableFunction &function) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("IcebergScan serialization not implemented"));
}
static std::unique_ptr<FunctionData> IcebergScanDeserialize(Deserializer &deserializer, BoundTableFunction &function) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("IcebergScan deserialization not implemented"));
}

BindInfo IcebergBindInfo(const optional_ptr<FunctionData> bind_data) {
	auto &multi_file_data = bind_data->Cast<MultiFileBindData>();
	auto &file_list = multi_file_data.file_list->Cast<IcebergMultiFileList>();
	auto table = file_list.GetTable();
	BindInfo result = table ? BindInfo(*table) : BindInfo(ScanType::EXTERNAL);

	auto &planner = file_list.GetScanPlanner();
	if (!planner.HasScanInfo()) {
		return result;
	}
	auto &snapshot_info = planner.GetSnapshot();
	auto &table_uuid = planner.GetMetadata().table_uuid;
	if (!table_uuid.empty()) {
		result.InsertOption("table_uuid", Value(table_uuid));
	}
	result.InsertOption("schema_id", Value::INTEGER(snapshot_info.schema_id));
	// Omitted for empty tables, and when uncommitted transaction-local changes are also scanned
	if (snapshot_info.snapshot && snapshot_info.snapshot->snapshot_id && !planner.HasTransactionData()) {
		result.InsertOption("snapshot_id", Value::BIGINT(*snapshot_info.snapshot->snapshot_id));
	}
	return result;
}

static void IcebergSetScanOrder(ClientContext &context, std::unique_ptr<RowGroupOrderOptions> order_options,
                                optional_ptr<FunctionData> bind_data) {
	auto &multi_file_data = bind_data->Cast<MultiFileBindData>();
	auto &file_list = multi_file_data.file_list->Cast<IcebergMultiFileList>();
	file_list.GetScanPlanner().SetScanOrder(std::move(order_options));
}

static bool IcebergScanSupportsPushdownType(const FunctionData &bind_data_p, idx_t column_id) {
	// Don't push down filters on the _row_id virtual column
	if (column_id == COLUMN_IDENTIFIER_ROW_ID) {
		return false;
	}

	// Default behavior for other columns
	return true;
}

TableFunctionSet IcebergFunctions::GetIcebergScanFunction(ExtensionLoader &loader) {
	// The iceberg_scan function is constructed by grabbing the parquet scan from the Catalog, then injecting the
	// IcebergMultiFileReader into it to create a Iceberg-based multi file read

	auto &parquet_scan = loader.GetTableFunction("parquet_scan");
	auto parquet_scan_copy = parquet_scan.functions;

	parquet_scan_copy.ApplyToFunctions([](TableFunction &function) {
		// Register the MultiFileReader as the driver for reads
		function.get_multi_file_reader = IcebergMultiFileReader::CreateInstance;
		function.late_materialization = false;

		// Unset all of these: they are either broken, very inefficient.
		// TODO: implement/fix these
		function.serialize = IcebergScanSerialize;
		function.deserialize = IcebergScanDeserialize;

		function.statistics = nullptr;
		function.table_scan_progress = nullptr;
		function.get_bind_info = IcebergBindInfo;
		function.get_virtual_columns = IcebergVirtualColumns;
		function.get_partition_stats = IcebergMultiFileReader::IcebergGetPartitionStats;
		function.set_scan_order = IcebergSetScanOrder;
		function.supports_pushdown_type = IcebergScanSupportsPushdownType;

		// Schema param is just confusing here, so the options are rebuilt without it
		auto &signature = function.GetSignature();
		signature.ExtendTypedKwargs([](TypedKwargs &options) {
			TypedKwargs without_schema;
			for (auto &option : options.GetOptions()) {
				if (option.name == "schema") {
					continue;
				}
				without_schema.Add(option.name, option.type);
				for (auto &alias : option.aliases) {
					without_schema.Alias(alias);
				}
			}
			options = std::move(without_schema);
		});
		AddNamedParameters(function);

		function.SetName("iceberg_scan");
	});

	parquet_scan_copy.SetName("iceberg_scan");
	return parquet_scan_copy;
}

} // namespace duckdb
