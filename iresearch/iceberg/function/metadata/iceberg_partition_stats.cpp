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
#include "iresearch/planner/binder.hpp"
#include "iresearch/parser/expression/comparison_expression.hpp"
#include "iresearch/parser/expression/star_expression.hpp"
#include "iresearch/parser/tableref/subqueryref.hpp"
#include "iresearch/parser/tableref/emptytableref.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/planner/operator/logical_comparison_join.hpp"
#include "iresearch/common/file_opener.hpp"
#include "iresearch/common/file_system.hpp"
#include <string>

#include "iresearch/iceberg/function/iceberg_functions.hpp"
#include "iresearch/iceberg/common/iceberg_utils.hpp"
#include "iresearch/iceberg/core/metadata/iceberg_table_metadata.hpp"
#include "iresearch/iceberg/core/metadata/manifest/iceberg_manifest.hpp"
#include "iresearch/iceberg/core/metadata/manifest/iceberg_manifest_list.hpp"

#include <numeric>

namespace duckdb {

struct IcebergPartitionStatsBindData : public TableFunctionData {
	IcebergSnapshotScanInfo snapshot_to_scan;
	IcebergTableMetadata metadata {IcebergTableMetadataSchemas {}};
	optional_ptr<const IcebergTableSchema> schema;
	irs::containers::NodeHashMap<uint64_t, ColumnIndex> source_to_column_id;
	std::unique_ptr<IcebergManifestList> iceberg_table;
};

struct IcebergPartitionStatsGlobalTableFunctionState : public GlobalTableFunctionState {
public:
	IcebergPartitionStatsGlobalTableFunctionState() {

	};

	static std::unique_ptr<GlobalTableFunctionState> Init(ClientContext &context, TableFunctionInitInput &input) {
		return std::make_unique<IcebergPartitionStatsGlobalTableFunctionState>();
	}

	idx_t current_manifest_idx = 0;
	idx_t current_manifest_entry_idx = 0;
};

static std::unique_ptr<FunctionData> IcebergPartitionStatsBind(ClientContext &context, TableFunctionBindInput &input,
                                                          std::vector<LogicalType> &return_types,
                                                          std::vector<Identifier> &names) {
	// return a TableRef that contains the scans for the
	auto ret = std::make_unique<IcebergPartitionStatsBindData>();

	auto input_string = input.inputs[0].ToString();
	IcebergOptions options(input.named_parameters);
	CatalogEntryRetriever own_retriever(context);
	auto &retriever = input.binder ? input.binder->EntryRetriever() : own_retriever;
	auto resolved_metadata = IcebergUtils::ResolveTableMetadata(retriever, input_string, options);
	ret->metadata = std::move(resolved_metadata.metadata);

	ret->snapshot_to_scan = ret->metadata.GetSnapshot(*options.snapshot_lookup);

	if (ret->snapshot_to_scan.snapshot) {
		ret->iceberg_table = IcebergManifestList::Load(resolved_metadata.table_location, ret->metadata,
		                                               ret->snapshot_to_scan, context, options);
		ret->schema = ret->metadata.GetSchemaFromId(ret->snapshot_to_scan.schema_id);

		ret->source_to_column_id = ret->schema->GetSourceIdMap();
	}

	names.emplace_back("manifest_path");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("added_snapshot_id");
	return_types.emplace_back(LogicalType::BIGINT);

	names.emplace_back("partition_spec_id");
	return_types.emplace_back(LogicalType::INTEGER);

	names.emplace_back("partition_field_id");
	return_types.emplace_back(LogicalType::UBIGINT);

	names.emplace_back("partition_field_name");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("partition_source_columns");
	return_types.emplace_back(LogicalType::LIST(LogicalType::VARCHAR));

	names.emplace_back("partition_field_transform");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("partition_field_type");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("lower_bound");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("upper_bound");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("contains_null");
	return_types.emplace_back(LogicalType::BOOLEAN);

	names.emplace_back("contains_nan");
	return_types.emplace_back(LogicalType::BOOLEAN);

	return std::move(ret);
}

static void AddString(Vector &vec, idx_t index, string_t &&str) {
	FlatVector::GetDataMutable<string_t>(vec)[index] = StringVector::AddString(vec, std::move(str));
}

static void IcebergPartitionStatsFunction(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	auto &bind_data = data.bind_data->Cast<IcebergPartitionStatsBindData>();
	auto &global_state = data.global_state->Cast<IcebergPartitionStatsGlobalTableFunctionState>();

	if (!bind_data.iceberg_table) {
		//! Table is empty
		return;
	}

	idx_t out = 0;
	auto &schema = bind_data.schema->columns;
	auto &table_entries = bind_data.iceberg_table->GetManifestFilesConst();
	auto &metadata = bind_data.metadata;
	for (; global_state.current_manifest_idx < table_entries.size(); global_state.current_manifest_idx++) {
		auto &table_entry = table_entries[global_state.current_manifest_idx];
		auto &manifest = table_entry.file;
		auto &field_summaries = manifest.partitions.field_summary;

		auto spec_id = manifest.partition_spec_id;
		auto partition_spec_it = metadata.partition_specs.find(spec_id);
		if (partition_spec_it == metadata.partition_specs.end()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATA_CORRUPTED),
			                ERR_MSG("Manifest ", manifest.manifest_path, " references 'partition_spec_id' ", spec_id,
			                        " which doesn't exist"));
		}
		auto &partition_spec = partition_spec_it->second;
		for (; global_state.current_manifest_entry_idx < field_summaries.size();
		     global_state.current_manifest_entry_idx++) {
			if (out >= STANDARD_VECTOR_SIZE) {
				output.SetChildCardinality(out);
				return;
			}
			auto &field_summary = field_summaries[global_state.current_manifest_entry_idx];
			auto &field = partition_spec.fields[global_state.current_manifest_entry_idx];

			const auto &column_id = bind_data.source_to_column_id.at(field.source_id);
			auto &column = IcebergTableSchema::GetFromColumnIndex(schema, column_id, 0);
			auto result_type = field.transform.GetSerializedType(column.type);

			idx_t col = 0;
			//! manifest_path
			AddString(output.data[col++], out, string_t(manifest.manifest_path));
			//! added_snapshot_id
			D_ASSERT(manifest.added_snapshot_id);
			FlatVector::GetDataMutable<int64_t>(output.data[col++])[out] = *manifest.added_snapshot_id;
			//! partition_spec_id
			FlatVector::GetDataMutable<int32_t>(output.data[col++])[out] = manifest.partition_spec_id;
			//! partition_field_id
			FlatVector::GetDataMutable<uint64_t>(output.data[col++])[out] = field.partition_field_id;
			//! partition_field_name
			AddString(output.data[col++], out, string_t(field.GetPartitionSpecFieldName()));
			//! partition_source_columns
			output.data[col++].SetValue(out, Value::LIST({column.name}));
			//! partition_field_transform
			AddString(output.data[col++], out, string_t(field.transform.RawType()));

			auto stats = IcebergPredicateStats::DeserializeBounds(context, field_summary.lower_bound,
			                                                      field_summary.upper_bound, column.name, result_type);
			//! partition_field_type
			AddString(output.data[col++], out, string_t(result_type.ToString()));

			//! lower_bound
			if (stats.lower_bound) {
				AddString(output.data[col++], out, string_t(stats.lower_bound->ToString()));
			} else {
				output.data[col++].SetValue(out, Value(LogicalType::VARCHAR));
			}
			//! upper_bound
			if (stats.upper_bound) {
				AddString(output.data[col++], out, string_t(stats.upper_bound->ToString()));
			} else {
				output.data[col++].SetValue(out, Value(LogicalType::VARCHAR));
			}

			//! contains_null
			FlatVector::GetDataMutable<bool>(output.data[col++])[out] = field_summary.contains_null;
			//! contains_nan
			output.data[col++].SetValue(out, field_summary.contains_nan ? Value::BOOLEAN(*field_summary.contains_nan)
			                                                            : Value(LogicalType::BOOLEAN));

			out++;
		}
		global_state.current_manifest_entry_idx = 0;
	}
	output.SetChildCardinality(out);
}

TableFunctionSet IcebergFunctions::GetIcebergPartitionStatsFunction() {
	TableFunctionSet function_set("iceberg_partition_stats");
	TableFunction fun(FunctionSignature().AddPositionalOnly("path", LogicalType::VARCHAR),
	                  IcebergPartitionStatsFunction, IcebergPartitionStatsBind,
	                  IcebergPartitionStatsGlobalTableFunctionState::Init);

	fun.GetSignature().WithTypedKwargs("options", [&](TypedKwargs &options) {
		options.Add("allow_moved_paths", LogicalType::BOOLEAN)
		    .Add("metadata_compression_codec", LogicalType::VARCHAR)
		    .Add("version", LogicalType::ANY)
		    .Add("version_name_format", LogicalType::VARCHAR)
		    .Add("snapshot_from_timestamp", LogicalType::ANY)
		    .Add("snapshot_from_id", LogicalType::UBIGINT);
	});
	function_set.AddFunction(fun);
	return function_set;
}

} // namespace duckdb
