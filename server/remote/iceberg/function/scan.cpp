#include "server/catalog/entry/table.hpp"
#include "server/catalog/entry/table_function.hpp"
#include "server/planner/join_type.hpp"
#include "server/parser/query_node/select.hpp"
#include "server/parser/tableref/join.hpp"
#include "server/parser/joinref_type.hpp"
#include "server/parser/tableref_type.hpp"
#include "server/parser/tableref/table_function.hpp"
#include "server/parser/query_node/recursive_cte.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/expression/conjunction.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/parser/expression/comparison.hpp"
#include "server/parser/expression/star.hpp"
#include "server/parser/tableref/subquery.hpp"
#include "server/parser/tableref/empty.hpp"
#include "server/planner/operator/get.hpp"
#include "server/planner/operator/comparison_join.hpp"
#include "server/execution/scan/row_group_reorderer.hpp"
#include "iresearch/io/files/opener.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "server/function/built_in_functions.hpp"

#include "server/remote/iceberg/utils.hpp"
#include "server/remote/iceberg/planning/multi_file_reader.hpp"
#include "server/remote/iceberg/function/functions.hpp"
#include "server/remote/iceberg/catalog/table_schema_version.hpp"

#include "server/formats/multi_file/states.hpp"
#include "server/function/partition_stats.hpp"
#include "iresearch/types/statistics/numeric.hpp"
#include "iresearch/types/statistics/string.hpp"
#include "server/remote/iceberg/metadata/column_definition.hpp"
#include "server/remote/iceberg/expression/predicate_stats.hpp"
#include "server/remote/iceberg/expression/value.hpp"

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
	throw NotImplementedException("IcebergScan serialization not implemented");
}
static std::unique_ptr<FunctionData> IcebergScanDeserialize(Deserializer &deserializer, BoundTableFunction &function) {
	throw NotImplementedException("IcebergScan deserialization not implemented");
}

BindInfo IcebergBindInfo(const optional_ptr<FunctionData> bind_data) {
	auto &multi_file_data = bind_data->Cast<MultiFileBindData>();
	auto &file_list = multi_file_data.file_list->Cast<IcebergMultiFileList>();
	auto table = file_list.GetTable();
	return table ? BindInfo(*table) : BindInfo(ScanType::EXTERNAL);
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

TableFunctionSet IcebergFunctions::GetIcebergScanFunction(BuiltinFunctions &loader) {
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
