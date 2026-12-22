#include "iresearch/iceberg/function/iceberg_functions.hpp"

#include "iresearch/iceberg/catalog/rest/catalog_entry/table/iceberg_table.hpp"
#include "iresearch/iceberg/catalog/rest/catalog_entry/table/iceberg_table_schema_version.hpp"
#include "iresearch/iceberg/common/iceberg_utils.hpp"
#include "iresearch/iceberg/core/metadata/partition/iceberg_partition_constants.hpp"
#include "iresearch/common/types/vector.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/iceberg/planning/scan_plan/iceberg_scan_planner.hpp"
#include "iresearch/iceberg/function/scan_planning/iceberg_scan_task_codec.hpp"
#include "iresearch/iceberg/function/scan_planning/iceberg_row_filter.hpp"
#include "iresearch/utils/containers/reserve.hpp"

#include <absl/container/btree_map.h>
#include <absl/strings/str_cat.h>

namespace duckdb {

struct IcebergScanPlanBindData : public TableFunctionData {
	IcebergScanPlanBindData(IcebergTableSchemaVersion *table, std::shared_ptr<IcebergScanInfo> scan_info,
	                        const IcebergOptions &options)
	    : table(table), scan_info(std::move(scan_info)), options(options) {
	}

	//! The catalog table being planned, or null for a table given by its
	//! location.
	IcebergTableSchemaVersion *table;
	std::shared_ptr<IcebergScanInfo> scan_info;
	IcebergOptions options;
	bool produce_sequence_number = false;
	LogicalType partition_type;
	Value row_filter = Value(LogicalType::VARCHAR);
	std::unique_ptr<Expression> filter_expression;
};

struct IcebergScanPlanGlobalState : public GlobalTableFunctionState {
	explicit IcebergScanPlanGlobalState(ClientContext &context, const IcebergScanPlanBindData &bind)
	    : planner(std::make_unique<IcebergScanPlanner>(context, bind.scan_info, bind.scan_info->metadata_path, bind.options)),
	      metadata(LogicalType::VARIANT(), 1) {
		if (bind.table) {
			auto &table = *bind.table;
			// Vended credentials are transaction-scoped, so recreate them on every
			// execution.
			table.PrepareIcebergScanFromEntry(context);
			planner->SetTable(table);
		} else {
			// A table given by its location has no catalog to plan it.
			planner->DisableServerSidePlanning();
		}
		if (bind.produce_sequence_number) {
			// The server planning API does not yet provide file sequence numbers.
			planner->DisableServerSidePlanning();
		}
		if (bind.filter_expression) {
			std::vector<ColumnIndex> columns;
			columns.reserve(bind.scan_info->schema.columns.size());
			for (idx_t i = 0; i < bind.scan_info->schema.columns.size(); i++) {
				columns.emplace_back(i);
			}
			auto filters = IcebergRowFilter::TableFilters(context, *bind.filter_expression, columns, done);
			IcebergTableFilters planning_filters;
			for (auto &entry : filters) {
				planning_filters.PushFilter(
				    columns[entry.GetIndex().GetIndex()],
				    ExpressionFilter::GetExpressionFilter(entry.Filter(), "iceberg_scan_plan").Copy());
			}
			planner = planner->CreateView(std::move(planning_filters));
		}
		Vector json(LogicalType::JSON(), 1);
		json.SetValue(0, Value(bind.scan_info->metadata.ToJSON()));
		VectorOperations::Cast(context, json, metadata, 1);
		metadata.SetVectorType(VectorType::CONSTANT_VECTOR);
	}

	std::unique_ptr<IcebergScanPlanner> planner;
	Vector metadata;
	idx_t file_id = 0;
	bool done = false;

	static std::unique_ptr<GlobalTableFunctionState> Init(ClientContext &context, TableFunctionInitInput &input) {
		return std::make_unique<IcebergScanPlanGlobalState>(context, input.bind_data->Cast<IcebergScanPlanBindData>());
	}
};

static std::unique_ptr<FunctionData> IcebergScanPlanBind(ClientContext &context, TableFunctionBindInput &input,
                                                    std::vector<LogicalType> &return_types, std::vector<Identifier> &names) {
	if (input.inputs[0].IsNull()) {
		throw InvalidInputException("Expected a table name (catalog.schema.table) "
		                            "or a table location, got NULL");
	}
	auto input_string = input.inputs[0].ToString();
	for (const auto &parameter : input.named_parameters) {
		if (parameter.second.IsNull()) {
			if (parameter.first == "row_filter") {
				throw InvalidInputException("iceberg_scan_plan row_filter cannot be NULL");
			}
			if (parameter.first == "produce_sequence_number") {
				throw InvalidInputException("iceberg_scan_plan produce_sequence_number cannot be NULL");
			}
			throw InvalidInputException("iceberg_scan_plan snapshot arguments cannot be NULL");
		}
	}
	IcebergOptions options(input.named_parameters);
	// A catalog table is planned from the catalog's pinned metadata; anything
	// else is a table location or metadata file, resolved exactly as iceberg_scan
	// resolves it (version hint, version, options).
	IcebergTableSchemaVersion *table_entry = nullptr;
	std::shared_ptr<IcebergScanInfo> scan_info;
	CatalogEntryRetriever own_retriever(context);
	auto &retriever = input.binder ? input.binder->EntryRetriever() : own_retriever;
	optional_ptr<CatalogEntry> catalog_entry;
	if (const auto table_name = IcebergUtils::ParseFullName(input_string)) {
		EntryLookupInfo table_lookup(CatalogType::TABLE_ENTRY, *table_name);
		catalog_entry = retriever.GetEntry(AclMode::NoRights, table_lookup, OnEntryNotFound::RETURN_NULL);
	}
	if (catalog_entry) {
		if (catalog_entry->type != CatalogType::TABLE_ENTRY) {
			throw InvalidInputException("'%s' is not a table", input_string);
		}
		auto &table = catalog_entry->Cast<TableCatalogEntry>();
		if (table.catalog.GetCatalogType() != "iceberg") {
			throw InvalidInputException("Table '%s' is not an Iceberg REST catalog table", input_string);
		}
		table_entry = &table.Cast<IcebergTableSchemaVersion>();
		auto &metadata = table_entry->table_info.table_metadata;
		auto snapshot = metadata.GetSnapshot(*options.snapshot_lookup);
		auto &schema = metadata.GetSchemaFromId(snapshot.schema_id);
		auto &fs = FileSystem::GetFileSystem(context);
		scan_info = std::make_shared<IcebergScanInfo>(metadata.GetMetadataPath(fs), metadata, snapshot, schema);
		if (options.snapshot_lookup->IsLatest() && table_entry->table_info.transaction_data) {
			scan_info->transaction_data = table_entry->table_info.transaction_data.get();
		}
	} else {
		auto resolved = IcebergUtils::ResolveTableMetadata(retriever, input_string, options);
		auto temp_data = std::make_unique<IcebergScanTemporaryData>(std::move(resolved.metadata));
		auto &metadata = temp_data->metadata;
		auto snapshot = metadata.GetSnapshot(*options.snapshot_lookup);
		auto &schema = metadata.GetSchemaFromId(snapshot.schema_id);
		scan_info = std::make_shared<IcebergScanInfo>(resolved.table_location, std::move(temp_data), snapshot, schema);
	}
	auto &metadata = scan_info->metadata;
	auto &schema = scan_info->schema;
	auto ret = std::make_unique<IcebergScanPlanBindData>(table_entry, std::move(scan_info), options);
	auto produce_sequence_number = input.named_parameters.find("produce_sequence_number");
	if (produce_sequence_number != input.named_parameters.end()) {
		ret->produce_sequence_number = BooleanValue::Get(produce_sequence_number->second);
	}

	auto row_filter = input.named_parameters.find("row_filter");
	if (row_filter != input.named_parameters.end()) {
		ret->row_filter = row_filter->second;
		ret->filter_expression = IcebergRowFilter::Bind(context, StringValue::Get(ret->row_filter),
		                                                IcebergScanTaskCodec::SchemaType(schema));
	}

	// Include historical identity sources even when they are absent from the
	// selected output schema.
	absl::btree_map<uint64_t, LogicalType> sources;
	for (const auto &spec : metadata.partition_specs) {
		for (const auto &field : spec.second.fields) {
			auto type = IcebergPartitionConstants::GetType(field.source_id, schema, metadata.GetSchemas());
			if (field.transform == IcebergTransformType::IDENTITY && type) {
				sources.emplace(field.source_id, *type);
			}
		}
	}
	child_list_t<LogicalType> constants;
	constants.reserve(sources.size());
	for (const auto &source : sources) {
		constants.emplace_back(absl::StrCat(source.first), source.second);
	}
	ret->partition_type = LogicalType::STRUCT(std::move(constants));

	const auto columns = IcebergScanTaskCodec::Columns(ret->partition_type, IcebergScanTaskCodec::SchemaType(schema),
	                                                   options.allow_moved_paths);
	irs::containers::ReserveMore(names, columns.size());
	irs::containers::ReserveMore(return_types, columns.size());
	for (auto &column : columns) {
		names.emplace_back(column.first);
		return_types.push_back(column.second);
	}
	return std::move(ret);
}

static void IcebergScanPlanFunction(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	auto &bind = data.bind_data->Cast<IcebergScanPlanBindData>();
	auto &state = data.global_state->Cast<IcebergScanPlanGlobalState>();
	if (state.done) {
		return;
	}
	idx_t count = 0;
	for (; count < STANDARD_VECTOR_SIZE; count++, state.file_id++) {
		auto task = state.planner->GetScanTask(state.file_id);
		if (!task) {
			state.done = true;
			break;
		}
		// Server planning uses synthetic sequence numbers internally; export only
		// when requested.
		if (!bind.produce_sequence_number) {
			task->sequence_number = std::nullopt;
		}
		if (bind.options.allow_moved_paths) {
			output.data[IcebergScanTaskCodec::ORIGINAL_FILE_PATH].SetValue(count, Value(task->original_file_path));
			auto& fs = FileSystem::GetFileSystem(context);
			for (auto& file : task->delete_files) {
				file.file_path = IcebergUtils::GetFullPath(state.planner->GetPath(), state.planner->GetMetadata().location,
				                                           file.file_path, fs);
			}
		}
		IcebergScanTaskCodec::WriteTask(*task, output, count);
	}
	output.data[IcebergScanTaskCodec::ROW_FILTER].Reference(bind.row_filter, count_t(count));
	auto snapshot = bind.scan_info->snapshot_info.snapshot;
	IcebergScanTaskCodec::WriteContext(output, count, snapshot ? snapshot->snapshot_id : std::nullopt,
	                                   bind.scan_info->snapshot_info.schema_id, state.metadata);
}

TableFunctionSet IcebergFunctions::GetIcebergScanPlanFunction() {
	TableFunctionSet function_set("iceberg_scan_plan");
	auto fun = TableFunction({LogicalType::VARCHAR}, IcebergScanPlanFunction, IcebergScanPlanBind,
	                         IcebergScanPlanGlobalState::Init);

	fun.GetSignature().WithTypedKwargs("options", [&](TypedKwargs &options) {
		options.Add("row_filter", LogicalType::VARCHAR)
		    .Add("produce_sequence_number", LogicalType::BOOLEAN)
		    .Add("snapshot_from_id", LogicalType::UBIGINT)
		    .Add("snapshot_from_timestamp", LogicalType::TIMESTAMP_MS)
		    // The location options iceberg_scan takes, for a table given by its
		    // location.
		    .Add("allow_moved_paths", LogicalType::BOOLEAN)
		    .Add("metadata_compression_codec", LogicalType::VARCHAR)
		    .Add("version", LogicalType::VARCHAR)
		    .Add("version_name_format", LogicalType::VARCHAR);
	});
	function_set.AddFunction(fun);
	return function_set;
}

} // namespace duckdb
