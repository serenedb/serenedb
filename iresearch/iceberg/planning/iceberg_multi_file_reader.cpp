#include "iresearch/iceberg/planning/iceberg_multi_file_reader.hpp"

#include "iresearch/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "iresearch/function/partition_stats.hpp"
#include "iresearch/logging/logger.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/function/function_binder.hpp"
#include "iresearch/execution/execution_context.hpp"
#include "iresearch/parallel/thread_context.hpp"
#include "iresearch/parser/tableref/table_function_ref.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/planner/expression/bound_comparison_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_operator_expression.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/planner/expression/bound_conjunction_expression.hpp"

#include "iresearch/iceberg/common/iceberg_utils.hpp"
#include "iresearch/iceberg/iceberg_logging.hpp"
#include "iresearch/iceberg/planning/iceberg_multi_file_list.hpp"
#include "iresearch/iceberg/planning/pruning/iceberg_predicate.hpp"
#include "iresearch/iceberg/core/expression/iceberg_predicate_stats.hpp"
#include "iresearch/iceberg/core/metadata/iceberg_table_metadata.hpp"
#include "iresearch/common/multi_file/multi_file_states.hpp"

#include <absl/strings/match.h>
#include <cstdint>
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

OpenFileInfo IcebergMultiFileReader::FileInfo(const std::string &path, const std::string &format, int64_t size,
                                              std::optional<int64_t> first_row_id, std::optional<int64_t> sequence_number) {
	if (!absl::EqualsIgnoreCase(format, "parquet")) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("File format '", format, "' not supported, only supports 'parquet' currently"));
	}
	if (path.empty() || size < 0) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("Iceberg data file requires a path and nonnegative size"));
	}
	OpenFileInfo result(path);
	result.extended_info = std::make_shared<ExtendedOpenFileInfo>();
	auto &options = result.extended_info->options;
	result.extended_info->file_size = NumericCast<idx_t>(size);
	options["validate_external_file_cache"] = Value::BOOLEAN(false);
	result.extended_info->etag = std::string();
	result.extended_info->last_modified = timestamp_t(0);
	if (first_row_id) {
		options["first_row_id"] = Value::BIGINT(*first_row_id);
	}
	if (sequence_number) {
		options["sequence_number"] = Value::BIGINT(*sequence_number);
	}
	return result;
}

IcebergEqualityDeleteFastFilter::BuildResult IcebergMultiFileReaderGlobalState::GetOrCreateEqualityDeleteFastFilter(
    const std::vector<std::reference_wrapper<const IcebergEqualityDeleteFile>> &delete_files,
    const IcebergEqualityDeleteReadState &read_state, const std::set<int32_t> &local_field_ids, ClientContext &context,
    Allocator &allocator) {
	return equality_delete_fast_filter_cache.GetOrCreate(delete_files, read_state.field_indexes, read_state.types,
	                                                     local_field_ids, context, allocator);
}

using MultiFileColumnPath = std::vector<idx_t>;

static void PopulateFieldIdMap(const std::vector<MultiFileColumnDefinition> &columns,
                               irs::containers::NodeHashMap<int32_t, MultiFileColumnPath> &field_id_map,
                               MultiFileColumnPath &column_path) {
	for (idx_t i = 0; i < columns.size(); i++) {
		auto &column = columns[i];
		column_path.push_back(i);
		if (!column.identifier.IsNull()) {
			field_id_map[column.GetIdentifierFieldId()] = column_path;
		}
		PopulateFieldIdMap(column.children, field_id_map, column_path);
		column_path.pop_back();
	}
}

static irs::containers::NodeHashMap<int32_t, MultiFileColumnPath> CreateFieldIdMap(const std::vector<MultiFileColumnDefinition> &columns) {
	irs::containers::NodeHashMap<int32_t, MultiFileColumnPath> result;
	MultiFileColumnPath column_path;
	PopulateFieldIdMap(columns, result, column_path);
	return result;
}

static const MultiFileColumnDefinition &GetColumnFromPath(const std::vector<MultiFileColumnDefinition> &columns,
                                                          const MultiFileColumnPath &column_path) {
	D_ASSERT(!column_path.empty());
	std::reference_wrapper<const std::vector<MultiFileColumnDefinition>> current_columns(columns);
	optional_ptr<const MultiFileColumnDefinition> result;
	for (auto column_index : column_path) {
		D_ASSERT(column_index < current_columns.get().size());
		result = current_columns.get()[column_index];
		current_columns = result->children;
	}
	return *result;
}

static ColumnIndex CreateColumnIndex(const MultiFileColumnPath &column_path) {
	D_ASSERT(!column_path.empty());
	ColumnIndex result(column_path.back());
	for (idx_t depth = column_path.size() - 1; depth > 0; depth--) {
		std::vector<ColumnIndex> children;
		children.push_back(std::move(result));
		result = ColumnIndex(column_path[depth - 1], std::move(children));
	}
	return result;
}

IcebergMultiFileReader::IcebergMultiFileReader(std::shared_ptr<TableFunctionInfo> function_info)
    : function_info(function_info) {
	row_id_column = std::make_unique<MultiFileColumnDefinition>("_row_id", LogicalType::BIGINT);
	row_id_column->identifier = Value::INTEGER(MultiFileReader::ROW_ID_FIELD_ID);
	last_updated_sequence_number_column =
	    std::make_unique<MultiFileColumnDefinition>("_last_updated_sequence_number", LogicalType::BIGINT);
	last_updated_sequence_number_column->identifier = Value::INTEGER(MultiFileReader::LAST_UPDATED_SEQUENCE_NUMBER_ID);
}

std::unique_ptr<MultiFileReader> IcebergMultiFileReader::CreateInstance(const BoundTableFunction &table) {
	return std::make_unique<IcebergMultiFileReader>(table.function_info);
}

std::shared_ptr<MultiFileList> IcebergMultiFileReader::CreateFileList(ClientContext &context, const std::vector<std::string> &paths,
                                                                 const FileGlobInput &glob_input) {
	if (paths.size() != 1) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("'iceberg_scan' only supports single path as input"));
	}

	//! Scan initiated from a REST Catalog
	auto scan_info = irs::utils::downCast<IcebergScanInfo>(function_info);
	return std::make_shared<IcebergMultiFileList>(context, scan_info, paths[0], options);
}

bool IcebergMultiFileReader::Bind(MultiFileOptions &options, MultiFileList &files, std::vector<LogicalType> &return_types,
                                  std::vector<Identifier> &names, MultiFileReaderBindData &bind_data) {
	auto &iceberg_multi_file_list = dynamic_cast<IcebergMultiFileList &>(files);

	iceberg_multi_file_list.GetScanPlanner().SetOptions(this->options);
	iceberg_multi_file_list.Bind(return_types, names);
	// FIXME: apply final transformation for 'file_row_number' ???
	auto &schema = iceberg_multi_file_list.GetScanPlanner().GetSchema().columns;
	auto &columns = bind_data.schema;
	for (auto &item : schema) {
		columns.push_back(item->GetMultiFileColumnDefinition());
	}

	bind_data.mapping = MultiFileColumnMappingMode::BY_FIELD_ID;
	return true;
}

void IcebergMultiFileReader::BindOptions(MultiFileOptions &options, MultiFileList &files,
                                         std::vector<LogicalType> &return_types, std::vector<Identifier> &names,
                                         MultiFileReaderBindData &bind_data) {
	// Disable all other multifilereader options
	options.auto_detect_hive_partitioning = false;
	options.hive_partitioning = false;
	options.union_by_name = false;

	MultiFileReader::BindOptions(options, files, return_types, names, bind_data);
}

IcebergMultiFileReaderGlobalState::IcebergMultiFileReaderGlobalState(const MultiFileList &file_list_p)
    : MultiFileReaderGlobalState({}, file_list_p, true) {
	if (auto iceberg_list = dynamic_cast<const IcebergMultiFileList *>(file_list.get())) {
		iceberg_list->GetScanPlanner().StartPrefetch();
	}
}

IcebergMultiFileReaderGlobalState::~IcebergMultiFileReaderGlobalState() {
	if (auto iceberg_list = dynamic_cast<const IcebergMultiFileList *>(file_list.get())) {
		iceberg_list->GetScanPlanner().StopPrefetch();
	}
}

std::unique_ptr<MultiFileReaderGlobalState>
IcebergMultiFileReader::InitializeGlobalState(ClientContext &context, const MultiFileOptions &file_options,
                                              const MultiFileReaderBindData &bind_data, const MultiFileList &file_list,
                                              const std::vector<MultiFileColumnDefinition> &global_columns,
                                              const std::vector<ColumnIndex> &global_column_ids) {
	return std::make_unique<IcebergMultiFileReaderGlobalState>(file_list);
}

// TODO: Audit equality-delete projection against Iceberg's normal projection rules, including name mapping.
// Dropped delete columns must still be read; genuinely absent columns default to NULL. The physical-field
// presence checks and NULL shortcuts below are not yet verified for all name-mapped files. In particular,
// a field resolvable through name mapping must not be treated as absent. Cover both the expression and
// fast-filter paths when addressing this limitation.
IcebergEqualityDeleteReadColumn IcebergMultiFileReader::AddEqualityDeleteColumn(
    const IcebergTableMetadataSchemas &schemas, int32_t field_id, std::vector<MultiFileColumnDefinition> &scan_columns,
    std::vector<ColumnIndex> &scan_column_ids, MultiFileReaderData &reader_data, ClientContext &context) {
	auto field_id_to_scan_column = CreateFieldIdMap(scan_columns);
	MultiFileColumnPath column_path;
	auto field_entry = field_id_to_scan_column.find(field_id);
	if (field_entry == field_id_to_scan_column.end()) {
		auto column = schemas.FindColumnByFieldId(field_id);
		if (!column) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATA_CORRUPTED),
			                ERR_MSG("Column ", field_id,
			                        " must be read to apply equality deletes, but no schema contains that field id"));
		}
		auto new_column = column->GetMultiFileColumnDefinition();
		// Equality-delete matching treats a field that is absent from a data file as NULL,
		// independently of any historical initial default.
		new_column.default_expression = ConstantExpression::FromValue(Value(new_column.type));
		scan_columns.push_back(std::move(new_column));
		column_path.push_back(scan_columns.size() - 1);
		DUCKDB_LOG(context, IcebergLogType, "Reading dropped column '%s' privately for equality deletes", column->name);
	} else {
		column_path = field_entry->second;
	}

	auto equality_column_id = CreateColumnIndex(column_path);
	auto root_column_index = equality_column_id.GetPrimaryIndex();
	auto &column = GetColumnFromPath(scan_columns, column_path);
	if (equality_column_id.HasChildren()) {
		equality_column_id.SetPushdownExtractType(scan_columns[root_column_index].type);
	}
	idx_t expression_index = DConstants::INVALID_INDEX;
	if (column_path.size() == 1) {
		//! A nested query projection can contain additional struct-extract expressions outside the scan.
		//! Always scan nested equality fields privately so their expression is independent of that projection.
		for (idx_t i = 0; i < scan_column_ids.size(); i++) {
			if (scan_column_ids[i] == equality_column_id) {
				expression_index = i;
				break;
			}
		}
	}
	if (expression_index == DConstants::INVALID_INDEX) {
		expression_index = scan_column_ids.size();
		scan_column_ids.push_back(std::move(equality_column_id));
		reader_data.extra_columns.push_back(column.type);
	}
	return {field_id, expression_index, column.type};
}

std::vector<IcebergEqualityDeleteReadColumn> IcebergMultiFileReader::AddEqualityDeleteColumns(
    const IcebergTableMetadataSchemas &schemas, const std::vector<std::reference_wrapper<const IcebergEqualityDeleteFile>> &delete_files,
    std::vector<MultiFileColumnDefinition> &scan_columns, std::vector<ColumnIndex> &scan_column_ids,
    MultiFileReaderData &reader_data, ClientContext &context) {
	std::set<int32_t> required_field_ids;
	for (auto &delete_file_ref : delete_files) {
		for (auto field_id : delete_file_ref.get().equality_ids) {
			required_field_ids.insert(field_id);
		}
	}

	std::vector<IcebergEqualityDeleteReadColumn> result;
	for (auto field_id : required_field_ids) {
		result.push_back(
		    AddEqualityDeleteColumn(schemas, field_id, scan_columns, scan_column_ids, reader_data, context));
	}
	return result;
}

static void ApplyFieldMapping(MultiFileColumnDefinition &col, const std::vector<IcebergFieldMapping> &mappings,
                              const case_insensitive_map_t<idx_t> &fields, ClientContext &context,
                              optional_ptr<MultiFileColumnDefinition> parent = nullptr) {
	if (!col.identifier.IsNull()) {
		return;
	}

	auto name = col.name;
	if (parent && parent->type.id() == LogicalTypeId::MAP && name == "key_value") {
		//! Deal with MAP, it has a 'key_value' child, which holds the 'key' + 'value' columns
		for (auto &child : col.children) {
			ApplyFieldMapping(child, mappings, fields, context, parent);
		}
		return;
	}
	if (parent && parent->type.id() == LogicalTypeId::LIST && name == "list") {
		//! Deal with LIST, it has a 'element' child, which has the column for the underlying list data
		name = "element";
	}

	auto it = fields.find(name.GetIdentifierName());
	if (it == fields.end()) {
		DUCKDB_LOG(context, IcebergLogType, "Column '%s' does not have a field-id, and no field-mapping exists for it!",
		           name);
		return;
	}
	auto &mapping = mappings[it->second];

	if (mapping.field_id != NumericLimits<int32_t>::Maximum()) {
		col.identifier = Value::INTEGER(mapping.field_id);
	}

	for (auto &child : col.children) {
		ApplyFieldMapping(child, mappings, mapping.field_mapping_indexes, context, col);
	}
}

void IcebergMultiFileReader::ApplyPartitionConstants(const irs::containers::NodeHashMap<int32_t, Value> &constants,
                                                     MultiFileReaderData &reader_data,
                                                     const std::vector<MultiFileColumnDefinition> &global_columns,
                                                     const std::vector<ColumnIndex> &global_column_ids) {
	irs::containers::NodeHashSet<int32_t> local_ids;
	for (auto &column : reader_data.reader->columns) {
		if (!column.identifier.IsNull()) {
			local_ids.insert(column.GetIdentifierFieldId());
		}
	}
	for (idx_t i = 0; i < global_column_ids.size(); i++) {
		auto &id = global_column_ids[i];
		if (id.IsVirtualColumn()) {
			continue;
		}
		auto &column = global_columns[id.GetPrimaryIndex()];
		auto field_id = column.GetIdentifierFieldId();
		auto value = constants.find(field_id);
		if (!local_ids.count(field_id) && value != constants.end() && !value->second.IsNull()) {
			reader_data.constant_map.Add(MultiFileGlobalIndex(i), value->second);
		}
	}
}

ReaderInitializeType IcebergMultiFileReader::InitializeReader(MultiFileReaderData &reader_data,
                                                              const MultiFileBindData &bind_data,
                                                              const std::vector<MultiFileColumnDefinition> &global_columns,
                                                              const std::vector<ColumnIndex> &global_column_ids,
                                                              optional_ptr<TableFilterSet> table_filters,
                                                              ClientContext &context, MultiFileGlobalState &gstate) {
	auto &iceberg_state = gstate.multi_file_reader_state->Cast<IcebergMultiFileReaderGlobalState>();
	const auto &multi_file_list = dynamic_cast<const IcebergMultiFileList &>(*iceberg_state.file_list);
	auto &planner = multi_file_list.GetScanPlanner();
	auto &metadata = planner.GetMetadata();
	auto file_id = reader_data.reader->file_list_idx.GetIndex();
	auto task = planner.GetScanTask(file_id);
	if (!task) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG("Unable to find Iceberg scan task for file index ", file_id));
	}
	return InitializeTaskReader(reader_data, bind_data, global_columns, global_column_ids, table_filters, context,
	                            gstate, metadata.GetSchemas(), metadata.mappings, multi_file_list.ProcessDeletes(*task),
	                            task->partition_constants);
}

ReaderInitializeType IcebergMultiFileReader::InitializeTaskReader(
    MultiFileReaderData &reader_data, const MultiFileBindData &bind_data,
    const std::vector<MultiFileColumnDefinition> &global_columns, const std::vector<ColumnIndex> &global_column_ids,
    optional_ptr<TableFilterSet> table_filters, ClientContext &context, MultiFileGlobalState &gstate,
    const IcebergTableMetadataSchemas &schemas, const std::vector<IcebergFieldMapping> &mappings,
    IcebergDeletePlan delete_plan, const irs::containers::NodeHashMap<int32_t, Value> &partition_constants) {
	auto &iceberg_state = gstate.multi_file_reader_state->Cast<IcebergMultiFileReaderGlobalState>();
	auto file_id = reader_data.reader->file_list_idx.GetIndex();

	//! Make a copy of the global columns+column_ids, if we have equality deletes we will add columns to this
	//! This is done so CreateMapping treats these columns as required for the current file,
	//! and sets up local_column_ids+expressions for these columns.
	auto scan_columns = global_columns;
	auto scan_column_ids = global_column_ids;
	auto read_columns = AddEqualityDeleteColumns(schemas, delete_plan.equality_deletes, scan_columns, scan_column_ids,
	                                             reader_data, context);
	auto equality_delete_state = std::make_unique<IcebergEqualityDeleteReadState>(std::move(read_columns));

	MultiFileReader::FinalizeBind(reader_data, bind_data.file_options, bind_data.reader_bind, scan_columns,
	                              scan_column_ids, context, gstate.multi_file_reader_state.get());

	auto &reader = *reader_data.reader;
	reader.deletion_filter = std::move(delete_plan.positional_deletes);

	auto &local_columns = reader_data.reader->columns;
	if (!mappings.empty()) {
		auto &root = mappings[0];
		for (auto &local_column : local_columns) {
			ApplyFieldMapping(local_column, mappings, root.field_mapping_indexes, context);
		}
	}
	ApplyPartitionConstants(partition_constants, reader_data, scan_columns, scan_column_ids);

	std::vector<bool> accelerated_files;
	Value fast_filter_setting;
	if (context.TryGetCurrentSetting("iceberg_equality_delete_fast_filter", fast_filter_setting) &&
	    fast_filter_setting.GetValue<bool>()) {
		std::set<int32_t> local_field_ids;
		for (auto &entry : CreateFieldIdMap(local_columns)) {
			local_field_ids.insert(entry.first);
		}
		auto built =
		    iceberg_state.GetOrCreateEqualityDeleteFastFilter(delete_plan.equality_deletes, *equality_delete_state,
		                                                      local_field_ids, context, BufferAllocator::Get(context));
		if (!delete_plan.equality_deletes.empty()) {
			idx_t accelerated_count = 0;
			for (auto accelerated : built.accelerated_files) {
				accelerated_count += accelerated;
			}
			DUCKDB_LOG(context, IcebergLogType, "Accelerated %llu of %llu equality-delete files using a hash filter",
			           accelerated_count, delete_plan.equality_deletes.size());
		}
		equality_delete_state->fast_filter = std::move(built.filter);
		accelerated_files = std::move(built.accelerated_files);
	}
	equality_delete_state->expression = CreateEqualityDeleteExpression(delete_plan.equality_deletes, local_columns,
	                                                                   *equality_delete_state, accelerated_files);
	iceberg_state.CacheEqualityDeleteReadState(file_id, std::move(equality_delete_state));

	return CreateMapping(context, reader_data, scan_columns, scan_column_ids, table_filters, gstate.file_list,
	                     bind_data.reader_bind, bind_data.virtual_columns);
}

void IcebergMultiFileReader::FinalizeBind(MultiFileReaderData &reader_data, const MultiFileOptions &file_options,
                                          const MultiFileReaderBindData &options,
                                          const std::vector<MultiFileColumnDefinition> &global_columns,
                                          const std::vector<ColumnIndex> &global_column_ids, ClientContext &context,
                                          optional_ptr<MultiFileReaderGlobalState> global_state) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("IcebergMultiFileReader::FinalizeBind is unreachable"));
}

std::unique_ptr<Expression> IcebergMultiFileReader::CreateEqualityDeleteExpression(
    const std::vector<std::reference_wrapper<const IcebergEqualityDeleteFile>> &delete_files,
    const std::vector<MultiFileColumnDefinition> &local_columns, const IcebergEqualityDeleteReadState &read_state,
    const std::vector<bool> &accelerated_files) {
	if (delete_files.empty()) {
		return nullptr;
	}

	//! Map every field id, including nested fields, to its path in 'local_columns'.
	auto id_to_local_column = CreateFieldIdMap(local_columns);

	//! Create a big CONJUNCTION_AND of all the rows, illustrative example:
	//! WHERE
	//!	(col1 != 'A' OR col2 != 'B') AND
	//!	(col1 != 'C' OR col2 != 'D') AND
	//!	(col1 != 'X' OR col2 != 'Y') AND
	//!	(col1 != 'Z' OR col2 != 'W')

	std::vector<std::unique_ptr<Expression>> rows;
	for (idx_t delete_file_idx = 0; delete_file_idx < delete_files.size(); delete_file_idx++) {
		if (delete_file_idx < accelerated_files.size() && accelerated_files[delete_file_idx]) {
			continue;
		}
		auto &delete_file_ref = delete_files[delete_file_idx];
		auto &delete_file = delete_file_ref.get();
		auto &equality_values = delete_file.equality_values;
		if (equality_values.size() == 0) {
			continue;
		}
		auto &equality_ids = delete_file.equality_ids;
		if (equality_values.ColumnCount() != equality_ids.size()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATA_CORRUPTED),
			                ERR_MSG("Equality delete file contains an unexpected number of columns"));
		}
		auto row_count = equality_values.size();
		for (idx_t row_index = 0; row_index < row_count; row_index++) {
			std::vector<std::unique_ptr<Expression>> equalities;
			for (idx_t column_index = 0; column_index < equality_ids.size(); column_index++) {
				auto field_id = equality_ids[column_index];
				auto constant = equality_values.GetValue(column_index, row_index);

				if (!id_to_local_column.count(field_id)) {
					//! A field absent from the data file is NULL for equality-delete matching,
					//! regardless of its Iceberg initial default.
					equalities.push_back(std::make_unique<BoundConstantExpression>(Value::BOOLEAN(!constant.IsNull())));
					continue;
				}

				auto state_entry = read_state.field_indexes.find(field_id);
				if (state_entry == read_state.field_indexes.end()) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
					                ERR_MSG("Missing private scan column for equality-delete field id ", field_id));
				}
				auto equality_column_index = state_entry->second;
				auto &column = read_state.columns[equality_column_index];
				auto bound_ref = std::make_unique<BoundReferenceExpression>(column.type, equality_column_index);
				if (!constant.IsNull()) {
					equalities.push_back(
					    BoundComparisonExpression::Create(ExpressionType::COMPARE_DISTINCT_FROM, std::move(bound_ref),
					                                      std::make_unique<BoundConstantExpression>(constant)));
				} else {
					auto is_not_null =
					    std::make_unique<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NOT_NULL, LogicalType::BOOLEAN);
					is_not_null->GetChildrenMutable().push_back(std::move(bound_ref));
					equalities.push_back(std::move(is_not_null));
				}
			}

			std::unique_ptr<Expression> filter;
			D_ASSERT(!equalities.empty());
			if (equalities.size() > 1) {
				auto conjunction_or = std::make_unique<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_OR);
				conjunction_or->GetChildrenMutable() = std::move(equalities);
				filter = std::move(conjunction_or);
			} else {
				filter = std::move(equalities[0]);
			}
			rows.push_back(std::move(filter));
		}
	}
	if (rows.empty()) {
		return nullptr;
	}

	std::unique_ptr<Expression> equality_delete_filter;
	D_ASSERT(!rows.empty());
	if (rows.size() == 1) {
		equality_delete_filter = std::move(rows[0]);
	} else {
		auto conjunction_and = std::make_unique<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_AND);
		conjunction_and->GetChildrenMutable() = std::move(rows);
		equality_delete_filter = std::move(conjunction_and);
	}
	return equality_delete_filter;
}

void IcebergMultiFileReader::FinalizeChunk(ClientContext &context, const MultiFileBindData &bind_data,
                                           BaseFileReader &reader, const MultiFileReaderData &reader_data,
                                           DataChunk &input_chunk, DataChunk &output_chunk,
                                           ExpressionExecutor &executor,
                                           optional_ptr<MultiFileReaderGlobalState> global_state) {
	D_ASSERT(global_state);
	auto &iceberg_state = global_state->Cast<IcebergMultiFileReaderGlobalState>();

	//! Base class finalization first
	MultiFileReader::FinalizeChunk(context, bind_data, reader, reader_data, input_chunk, output_chunk, executor,
	                               global_state);

	auto file_id = reader.file_list_idx.GetIndex();
	auto &equality_delete_state = iceberg_state.GetEqualityDeleteReadState(file_id);
	auto equality_delete_expression = equality_delete_state.expression.get();
	if (equality_delete_expression || equality_delete_state.fast_filter) {
		ExpressionExecutor equality_delete_executor(context);
		for (auto &column : equality_delete_state.columns) {
			D_ASSERT(column.expression_index < reader_data.expressions.size());
			equality_delete_executor.AddExpression(*reader_data.expressions[column.expression_index]);
		}
		DataChunk equality_delete_chunk;
		equality_delete_chunk.Initialize(context, equality_delete_state.types);
		equality_delete_executor.Execute(input_chunk, equality_delete_chunk);

		auto input_count = equality_delete_chunk.size();
		auto sel_vec = SelectionVector::Incremental(input_count);
		idx_t result_count = input_count;
		if (equality_delete_expression) {
			ExpressionExecutor filter_executor(context, *equality_delete_expression);
			result_count = filter_executor.SelectExpression(equality_delete_chunk, sel_vec);
		}
		if (equality_delete_state.fast_filter) {
			result_count = equality_delete_state.fast_filter->Filter(equality_delete_chunk, sel_vec, result_count);
		}
		output_chunk.Slice(sel_vec, result_count);
	}
}

bool IcebergMultiFileReader::ParseOption(const Identifier &key, const Value &val, MultiFileOptions &options,
                                         ClientContext &context) {
	auto &snapshot_lookup = this->options.snapshot_lookup;

	if (key == "allow_moved_paths") {
		this->options.allow_moved_paths = BooleanValue::Get(val);
		return true;
	}
	if (key == "metadata_compression_codec") {
		this->options.metadata_compression_codec = StringValue::Get(val);
		return true;
	}
	if (key == "version") {
		this->options.table_version = StringValue::Get(val.DefaultCastAs(LogicalType::VARCHAR));
		this->options.version_explicitly_set = true;
		return true;
	}
	if (key == "version_name_format") {
		auto value = StringValue::Get(val);
		auto string_substitutions = IcebergUtils::CountOccurrences(value, "%s");
		if (string_substitutions != 2) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
			                ERR_MSG("'version_name_format' has to contain two occurrences of '%s' in it, found ",
			                        string_substitutions));
		}
		this->options.version_name_format = value;
		return true;
	}
	if (key == "snapshot_from_id") {
		if (snapshot_lookup->GetSource() != SnapshotSource::LATEST) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
			                ERR_MSG("Can't use 'snapshot_from_id' in combination with 'snapshot_from_timestamp'"));
		}
		snapshot_lookup.emplace(IcebergSnapshotLookup::FromSnapshotId(val.GetValue<uint64_t>()));
		return true;
	}
	if (key == "snapshot_from_timestamp") {
		if (snapshot_lookup->GetSource() != SnapshotSource::LATEST) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
			                ERR_MSG("Can't use 'snapshot_from_id' in combination with 'snapshot_from_timestamp'"));
		}
		snapshot_lookup.emplace(IcebergSnapshotLookup::FromTimestamp(
		    val.DefaultCastAs(LogicalType::TIMESTAMP_MS).GetValue<timestamp_ms_t>()));
		return true;
	}
	return MultiFileReader::ParseOption(key, val, options, context);
}

static std::unique_ptr<Expression> ConstructVirtualRowIdExpression(ClientContext &context, const LogicalType &type,
                                                              const Value &val, idx_t local_idx) {
	auto row_id_expr = std::make_unique<BoundConstantExpression>(val);
	auto file_row_number = std::make_unique<BoundReferenceExpression>(type, local_idx);

	// generate the addition
	std::vector<std::unique_ptr<Expression>> children;
	children.push_back(std::move(row_id_expr));
	children.push_back(std::move(file_row_number));

	FunctionBinder binder(context);
	ErrorData error;
	auto function_expr =
	    binder.BindScalarFunction(Identifier::DefaultSchema(), "+", std::move(children), error, true, nullptr);
	if (error.HasError()) {
		error.Throw();
	}
	return function_expr;
}

MultiFileReaderVirtualColumnBinding IcebergMultiFileReader::GetVirtualColumnExpression(
    ClientContext &context, MultiFileReaderData &reader_data, const std::vector<MultiFileColumnDefinition> &local_columns,
    const idx_t column_id, const LogicalType &type, MultiFileLocalIndex local_idx) {
	if (column_id == COLUMN_IDENTIFIER_ROW_ID) {
		// row id column
		// this is computed as row_id_start + file_row_number OR read from the file
		// first check if the row id is explicitly defined in this file
		// get the row id start for this file
		if (!reader_data.file_to_be_opened.extended_info) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Extended info not found for reading row id column"));
		}
		auto &options = reader_data.file_to_be_opened.extended_info->options;
		auto entry = options.find("first_row_id");
		for (idx_t i = 0; i < local_columns.size(); i++) {
			auto &col = local_columns[i];
			if (col.identifier.IsNull()) {
				continue;
			}
			if (col.identifier.GetValue<int32_t>() == MultiFileReader::ROW_ID_FIELD_ID) {
				if (entry == options.end()) {
					//! There is no parent 'first_row_id' to inherit, simply reference the existing column
					return MultiFileReaderVirtualColumnBinding(*row_id_column.get());
				}

				auto computed_row_id =
				    ConstructVirtualRowIdExpression(context, type, entry->second, local_idx.GetIndex() + 1);
				// Create COALESCE(_row_id, computed_row_id)
				auto coalesce_expr = std::make_unique<BoundOperatorExpression>(ExpressionType::OPERATOR_COALESCE, type);
				auto file_row_id = std::make_unique<BoundReferenceExpression>(type, local_idx.GetIndex());
				coalesce_expr->GetChildrenMutable().push_back(std::move(file_row_id));
				coalesce_expr->GetChildrenMutable().push_back(std::move(computed_row_id));

				std::vector<idx_t> column_ids;
				column_ids.push_back(i);
				column_ids.push_back(MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER);
				return MultiFileReaderVirtualColumnBinding(std::move(coalesce_expr), std::move(column_ids));
			}
		}
		if (entry == options.end()) {
			//! No first-row-id can be found, version must be <3, just return null
			return MultiFileReaderVirtualColumnBinding(Value(LogicalType::BIGINT));
		}

		std::vector<idx_t> column_ids;
		column_ids.push_back(MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER);
		return MultiFileReaderVirtualColumnBinding(
		    ConstructVirtualRowIdExpression(context, type, entry->second, local_idx.GetIndex()), std::move(column_ids));
	}
	if (column_id == COLUMN_IDENTIFIER_LAST_SEQUENCE_NUMBER) {
		// get the row id start for this file
		if (!reader_data.file_to_be_opened.extended_info) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Missing extended info for data file"));
		}
		auto &options = reader_data.file_to_be_opened.extended_info->options;
		auto entry = options.find("sequence_number");
		for (idx_t i = 0; i < local_columns.size(); i++) {
			auto &col = local_columns[i];
			if (col.identifier.IsNull()) {
				continue;
			}
			if (col.identifier.GetValue<int32_t>() == MultiFileReader::LAST_UPDATED_SEQUENCE_NUMBER_ID) {
				if (entry == options.end()) {
					//! There is no parent 'sequence_number' to inherit, simply reference the existing column
					return MultiFileReaderVirtualColumnBinding(*last_updated_sequence_number_column.get());
				}
				auto &reader = *reader_data.reader;
				// add a projection for the _row_id column we found in the local schema
				reader.column_ids.push_back(MultiFileLocalColumnId(i));
				reader.column_indexes.push_back(ColumnIndex(i));

				auto computed_sequence_number = std::make_unique<BoundConstantExpression>(entry->second);
				// Create COALESCE(_last_updated_sequence_number, computed_sequence_number)
				auto coalesce_expr = std::make_unique<BoundOperatorExpression>(ExpressionType::OPERATOR_COALESCE, type);
				auto sequence_number = std::make_unique<BoundReferenceExpression>(type, local_idx.GetIndex());
				coalesce_expr->GetChildrenMutable().push_back(std::move(sequence_number));
				coalesce_expr->GetChildrenMutable().push_back(std::move(computed_sequence_number));

				std::vector<idx_t> column_ids;
				column_ids.push_back(i);
				column_ids.push_back(MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER);
				return MultiFileReaderVirtualColumnBinding(std::move(coalesce_expr), std::move(column_ids));
			}
		}
		if (entry == options.end()) {
			return MultiFileReaderVirtualColumnBinding(Value(LogicalType::BIGINT));
		}
		return MultiFileReaderVirtualColumnBinding(entry->second);
	}
	return MultiFileReader::GetVirtualColumnExpression(context, reader_data, local_columns, column_id, type, local_idx);
}

std::vector<PartitionStatistics> IcebergMultiFileReader::IcebergGetPartitionStats(ClientContext &context,
                                                                             GetPartitionStatsInput &input) {
	auto &bind_data = input.bind_data->Cast<MultiFileBindData>();
	std::vector<PartitionStatistics> result;
	auto &multi_file_list = bind_data.file_list->Cast<IcebergMultiFileList>();
	auto &scan_planner = multi_file_list.GetScanPlanner();
	scan_planner.GetStatistics(result);
	return result;
}

} // namespace duckdb
