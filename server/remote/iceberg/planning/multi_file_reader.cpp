////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "server/remote/iceberg/planning/multi_file_reader.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>

#include <cstdint>

#include "iresearch/runtime/log/logger.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/context.hpp"
#include "server/execution/thread_context.hpp"
#include "server/formats/multi_file/states.hpp"
#include "server/function/builtin/lookup.hpp"
#include "server/function/partition_stats.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/conjunction.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/operator.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/remote/iceberg/logging.hpp"
#include "server/remote/iceberg/metadata/table_metadata.hpp"
#include "server/remote/iceberg/options.hpp"
#include "server/remote/iceberg/planning/equality_delete_columns.hpp"
#include "server/remote/iceberg/planning/multi_file_list.hpp"
#include "server/remote/iceberg/planning/predicate.hpp"
#include "server/remote/iceberg/statistics/predicate_stats.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {

OpenFileInfo IcebergMultiFileReader::FileInfo(
  const std::string& path, const std::string& format, int64_t size,
  std::optional<int64_t> first_row_id, std::optional<int64_t> sequence_number) {
  if (!absl::EqualsIgnoreCase(format, "parquet")) {
    throw NotImplementedException(
      "File format '%s' not supported, only supports 'parquet' currently",
      format);
  }
  if (path.empty() || size < 0) {
    throw InvalidInputException(
      "Iceberg data file requires a path and nonnegative size");
  }
  OpenFileInfo result(path);
  result.extended_info = std::make_shared<ExtendedOpenFileInfo>();
  auto& options = result.extended_info->options;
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

IcebergEqualityDeleteFastFilter::BuildResult
IcebergMultiFileReaderGlobalState::GetOrCreateEqualityDeleteFastFilter(
  std::span<const std::reference_wrapper<const IcebergEqualityDeleteFile>>
    delete_files,
  const IcebergEqualityDeleteReadState& read_state, ClientContext& context,
  Allocator& allocator) {
  return equality_delete_fast_filter_cache.GetOrCreate(
    delete_files, read_state.field_indexes, read_state.types, context,
    allocator);
}

static irs::containers::FlatHashMap<int32_t, IcebergColumnPath>
CreateFieldIdMap(std::span<const MultiFileColumnDefinition> columns) {
  irs::containers::FlatHashMap<int32_t, IcebergColumnPath> result;
  IcebergEqualityDeleteColumns::ForEachFieldId(
    columns, [&](int32_t field_id, const IcebergColumnPath& path) {
      result[field_id] = path;
    });
  return result;
}

static const MultiFileColumnDefinition& GetColumnFromPath(
  const std::vector<MultiFileColumnDefinition>& columns,
  std::span<const idx_t> column_path) {
  D_ASSERT(!column_path.empty());
  std::reference_wrapper<const std::vector<MultiFileColumnDefinition>>
    current_columns(columns);
  optional_ptr<const MultiFileColumnDefinition> result;
  for (auto column_index : column_path) {
    D_ASSERT(column_index < current_columns.get().size());
    result = current_columns.get()[column_index];
    current_columns = result->children;
  }
  return *result;
}

static ColumnIndex CreateColumnIndex(std::span<const idx_t> column_path) {
  D_ASSERT(!column_path.empty());
  ColumnIndex result(column_path.back());
  for (idx_t depth = column_path.size() - 1; depth > 0; depth--) {
    std::vector<ColumnIndex> children;
    children.push_back(std::move(result));
    result = ColumnIndex(column_path[depth - 1], std::move(children));
  }
  return result;
}

IcebergMultiFileReader::IcebergMultiFileReader(
  std::shared_ptr<TableFunctionInfo> function_info)
  : function_info(function_info) {
  last_updated_sequence_number_column =
    std::make_unique<MultiFileColumnDefinition>("_last_updated_sequence_number",
                                                LogicalType::BIGINT);
  last_updated_sequence_number_column->identifier =
    Value::INTEGER(MultiFileReader::LAST_UPDATED_SEQUENCE_NUMBER_ID);
}

std::unique_ptr<MultiFileReader> IcebergMultiFileReader::CreateInstance(
  const BoundTableFunction& table) {
  return std::make_unique<IcebergMultiFileReader>(table.function_info);
}

std::shared_ptr<MultiFileList> IcebergMultiFileReader::CreateFileList(
  ClientContext& context, const std::vector<std::string>&,
  const FileGlobInput&) {
  return std::make_shared<IcebergMultiFileList>(
    context, downCast<IcebergScanInfo>(function_info));
}

std::unique_ptr<MultiFileList> IcebergMultiFileReader::ComplexFilterPushdown(
  ClientContext& context, MultiFileList& files, const MultiFileOptions&,
  MultiFilePushdownInfo& info,
  std::vector<std::unique_ptr<Expression>>& filters) {
  const auto* planned = dynamic_cast<const IcebergMultiFileList*>(&files);
  return planned ? planned->ComplexFilterPushdown(context, info, filters)
                 : nullptr;
}

std::unique_ptr<MultiFileList> IcebergMultiFileReader::DynamicFilterPushdown(
  const MultiFileList& files, MultiFileDynamicPushdownInfo& pushdown_info) {
  const auto* planned = dynamic_cast<const IcebergMultiFileList*>(&files);
  return planned ? planned->DynamicFilterPushdown(pushdown_info) : nullptr;
}

std::unique_ptr<NodeStatistics> IcebergMultiFileReader::GetCardinality(
  const MultiFileList& files) {
  const auto* planned = dynamic_cast<const IcebergMultiFileList*>(&files);
  return planned ? planned->GetScanPlanner().GetCardinality() : nullptr;
}

bool IcebergMultiFileReader::Bind(MultiFileOptions& options,
                                  MultiFileList& files,
                                  std::vector<LogicalType>& return_types,
                                  std::vector<Identifier>& names,
                                  MultiFileReaderBindData& bind_data) {
  auto& iceberg_multi_file_list = downCast<IcebergMultiFileList>(files);
  iceberg_multi_file_list.Bind(return_types, names);
  // FIXME: apply final transformation for 'file_row_number' ???
  auto& schema = iceberg_multi_file_list.GetScanPlanner().GetSchema().columns;
  auto& columns = bind_data.schema;
  irs::containers::ReserveMore(columns, schema.size());
  for (auto& item : schema) {
    columns.push_back(item->GetMultiFileColumnDefinition());
  }

  bind_data.mapping = MultiFileColumnMappingMode::BY_FIELD_ID;
  return true;
}

void IcebergMultiFileReader::BindOptions(MultiFileOptions& options,
                                         MultiFileList& files,
                                         std::vector<LogicalType>& return_types,
                                         std::vector<Identifier>& names,
                                         MultiFileReaderBindData& bind_data) {
  // Disable all other multifilereader options
  options.auto_detect_hive_partitioning = false;
  options.hive_partitioning = false;
  options.union_by_name = false;

  MultiFileReader::BindOptions(options, files, return_types, names, bind_data);
}

IcebergMultiFileReaderGlobalState::IcebergMultiFileReaderGlobalState(
  const MultiFileList& file_list_p)
  : MultiFileReaderGlobalState({}, file_list_p, true) {
  if (auto iceberg_list =
        dynamic_cast<const IcebergMultiFileList*>(file_list.get())) {
    iceberg_list->GetScanPlanner().StartPrefetch();
  }
}

IcebergMultiFileReaderGlobalState::~IcebergMultiFileReaderGlobalState() {
  if (auto iceberg_list =
        dynamic_cast<const IcebergMultiFileList*>(file_list.get())) {
    iceberg_list->GetScanPlanner().StopPrefetch();
  }
}

std::unique_ptr<MultiFileReaderGlobalState>
IcebergMultiFileReader::InitializeGlobalState(
  ClientContext& context, const MultiFileOptions& file_options,
  const MultiFileReaderBindData& bind_data, const MultiFileList& file_list,
  std::span<const MultiFileColumnDefinition> global_columns,
  const std::vector<ColumnIndex>& global_column_ids) {
  return std::make_unique<IcebergMultiFileReaderGlobalState>(file_list);
}

// TODO: Audit equality-delete projection against Iceberg's normal projection
// rules, including name mapping. Dropped delete columns must still be read;
// genuinely absent columns default to NULL. The physical-field presence checks
// and NULL shortcuts below are not yet verified for all name-mapped files. In
// particular, a field resolvable through name mapping must not be treated as
// absent. Cover both the expression and fast-filter paths when addressing this
// limitation.
IcebergEqualityDeleteReadColumn IcebergMultiFileReader::AddEqualityDeleteColumn(
  const IcebergTableMetadataSchemas& schemas, int32_t field_id,
  const irs::containers::FlatHashMap<int32_t, IcebergColumnPath>&
    field_id_to_scan_column,
  std::vector<MultiFileColumnDefinition>& scan_columns,
  std::vector<ColumnIndex>& scan_column_ids, MultiFileReaderData& reader_data,
  ClientContext& context) {
  IcebergColumnPath column_path;
  auto field_entry = field_id_to_scan_column.find(field_id);
  if (field_entry == field_id_to_scan_column.end()) {
    const auto schema = schemas.FindSchemaWithFieldId(field_id);
    if (!schema) {
      throw InvalidConfigurationException(
        "Column %d must be read to apply equality deletes, but no schema "
        "contains that field id",
        field_id);
    }
    const auto path = IcebergEqualityDeleteColumns::PathOf(*schema, field_id);
    if (path.empty()) {
      throw InvalidConfigurationException(
        "Column %d must be read to apply equality deletes, but it is inside a "
        "list or a map",
        field_id);
    }
    std::vector<MultiFileColumnDefinition> column;
    IcebergEqualityDeleteColumns::Add(column, path);
    // Equality-delete matching treats a field that is absent from a data file
    // as NULL, independently of any historical initial default.
    IcebergEqualityDeleteColumns::Finish(column[0]);
    scan_columns.push_back(std::move(column[0]));
    column_path.push_back(scan_columns.size() - 1);
    column_path.resize(path.size(), 0);
    DUCKDB_LOG(context, IcebergLogType,
               "Reading dropped column '%s' privately for equality deletes",
               path.back().get().name);
  } else {
    column_path = field_entry->second;
  }

  auto equality_column_id = CreateColumnIndex(column_path);
  auto root_column_index = equality_column_id.GetPrimaryIndex();
  auto& column = GetColumnFromPath(scan_columns, column_path);
  if (equality_column_id.HasChildren()) {
    equality_column_id.SetPushdownExtractType(
      scan_columns[root_column_index].type);
  }
  idx_t expression_index = DConstants::INVALID_INDEX;
  if (column_path.size() == 1) {
    //! A nested query projection can contain additional struct-extract
    //! expressions outside the scan. Always scan nested equality fields
    //! privately so their expression is independent of that projection.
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

std::vector<IcebergEqualityDeleteReadColumn>
IcebergMultiFileReader::AddEqualityDeleteColumns(
  const IcebergTableMetadataSchemas& schemas,
  std::span<const std::reference_wrapper<const IcebergEqualityDeleteFile>>
    delete_files,
  std::vector<MultiFileColumnDefinition>& scan_columns,
  std::vector<ColumnIndex>& scan_column_ids, MultiFileReaderData& reader_data,
  ClientContext& context) {
  std::set<int32_t> required_field_ids;
  for (auto& delete_file_ref : delete_files) {
    for (auto field_id : delete_file_ref.get().equality_ids) {
      required_field_ids.insert(field_id);
    }
  }

  std::vector<IcebergEqualityDeleteReadColumn> result;
  if (required_field_ids.empty()) {
    return result;
  }
  result.reserve(required_field_ids.size());
  const auto projected_fields = CreateFieldIdMap(scan_columns);
  for (auto field_id : required_field_ids) {
    result.push_back(
      AddEqualityDeleteColumn(schemas, field_id, projected_fields, scan_columns,
                              scan_column_ids, reader_data, context));
  }
  return result;
}

static bool HasFieldIds(std::span<const MultiFileColumnDefinition> columns) {
  return absl::c_any_of(columns, [](const MultiFileColumnDefinition& column) {
    return !column.identifier.IsNull() || HasFieldIds(column.children);
  });
}

static void ApplyFieldMapping(
  MultiFileColumnDefinition& col, std::span<const IcebergFieldMapping> mappings,
  const irs::containers::FlatHashMap<std::string, idx_t>& fields,
  ClientContext& context,
  optional_ptr<MultiFileColumnDefinition> parent = nullptr) {
  D_ASSERT(col.identifier.IsNull());
  auto name = col.name;
  if (parent && parent->type.id() == LogicalTypeId::MAP &&
      name == "key_value") {
    //! Deal with MAP, it has a 'key_value' child, which holds the 'key' +
    //! 'value' columns
    for (auto& child : col.children) {
      ApplyFieldMapping(child, mappings, fields, context, parent);
    }
    return;
  }
  if (parent && parent->type.id() == LogicalTypeId::LIST && name == "list") {
    //! Deal with LIST, it has a 'element' child, which has the column for the
    //! underlying list data
    name = "element";
  }

  auto it = fields.find(name.GetIdentifierName());
  if (it == fields.end()) {
    DUCKDB_LOG(context, IcebergLogType,
               "Column '%s' does not have a field-id, and no field-mapping "
               "exists for it!",
               name);
    return;
  }
  auto& mapping = mappings[it->second];

  if (mapping.field_id != std::numeric_limits<int32_t>::max()) {
    col.identifier = Value::INTEGER(mapping.field_id);
  }

  for (auto& child : col.children) {
    ApplyFieldMapping(child, mappings, mapping.field_mapping_indexes, context,
                      col);
  }
}

static void CollectFieldIds(std::span<const MultiFileColumnDefinition> columns,
                            irs::containers::FlatHashSet<int32_t>& ids) {
  for (const auto& column : columns) {
    if (!column.identifier.IsNull()) {
      ids.insert(column.GetIdentifierFieldId());
    }
    CollectFieldIds(column.children, ids);
  }
}

static Value GetSchemaDefault(const IcebergTableMetadataSchemas& schemas,
                              const MultiFileColumnDefinition& column) {
  const auto known = schemas.FindColumnByFieldId(column.GetIdentifierFieldId());
  return known ? known->GetInitialDefault().DefaultCastAs(column.type)
               : Value(column.type);
}

static std::optional<Value> GetPartitionDefault(
  const irs::containers::FlatHashMap<int32_t, Value>& constants,
  const IcebergTableMetadataSchemas& schemas,
  const MultiFileColumnDefinition& column) {
  if (const auto value = constants.find(column.GetIdentifierFieldId());
      value != constants.end()) {
    return value->second.DefaultCastAs(column.type);
  }
  if (column.type.id() != LogicalTypeId::STRUCT) {
    return std::nullopt;
  }
  bool has_value = false;
  std::vector<Value> children;
  children.reserve(column.children.size());
  for (const auto& child : column.children) {
    auto value = GetPartitionDefault(constants, schemas, child);
    has_value |= value && !value->IsNull();
    children.push_back(value ? std::move(*value)
                             : GetSchemaDefault(schemas, child));
  }
  return has_value
           ? std::optional{Value::STRUCT(column.type, std::move(children))}
           : std::nullopt;
}

static void DefaultToPartitionValues(
  const irs::containers::FlatHashMap<int32_t, Value>& constants,
  const irs::containers::FlatHashSet<int32_t>& local_ids,
  const IcebergTableMetadataSchemas& schemas,
  MultiFileColumnDefinition& column) {
  if (local_ids.contains(column.GetIdentifierFieldId())) {
    for (auto& child : column.children) {
      DefaultToPartitionValues(constants, local_ids, schemas, child);
    }
  } else if (const auto value =
               GetPartitionDefault(constants, schemas, column)) {
    column.default_expression = ConstantExpression::FromValue(*value);
  }
}

static void ApplyPartitionConstants(
  const irs::containers::FlatHashMap<int32_t, Value>& constants,
  const irs::containers::FlatHashSet<int32_t>& local_ids,
  const IcebergTableMetadataSchemas& schemas, MultiFileReaderData& reader_data,
  std::vector<MultiFileColumnDefinition>& scan_columns,
  std::span<const ColumnIndex> scan_column_ids) {
  if (constants.empty()) {
    return;
  }
  for (idx_t i = 0; i < scan_column_ids.size(); i++) {
    const auto& id = scan_column_ids[i];
    if (id.IsVirtualColumn()) {
      continue;
    }
    auto& column = scan_columns[id.GetPrimaryIndex()];
    const auto field_id = column.GetIdentifierFieldId();
    const auto value = constants.find(field_id);
    if (value != constants.end() && !local_ids.contains(field_id)) {
      reader_data.constant_map.Add(MultiFileGlobalIndex(i),
                                   value->second.DefaultCastAs(column.type));
    } else {
      DefaultToPartitionValues(constants, local_ids, schemas, column);
    }
  }
}

ReaderInitializeType IcebergMultiFileReader::InitializeReader(
  MultiFileReaderData& reader_data, const MultiFileBindData& bind_data,
  const std::vector<MultiFileColumnDefinition>& global_columns,
  const std::vector<ColumnIndex>& global_column_ids,
  optional_ptr<TableFilterSet> table_filters, ClientContext& context,
  MultiFileGlobalState& gstate) {
  auto& iceberg_state = downCast<IcebergMultiFileReaderGlobalState>(
    *gstate.multi_file_reader_state);
  const auto& multi_file_list =
    dynamic_cast<const IcebergMultiFileList&>(*iceberg_state.file_list);
  auto& planner = multi_file_list.GetScanPlanner();
  auto& metadata = planner.GetMetadata();
  auto file_id = reader_data.reader->file_list_idx.GetIndex();
  auto task = planner.GetScanTask(file_id);
  if (!task) {
    throw InternalException(
      "Unable to find Iceberg scan task for file index %llu", file_id);
  }
  return InitializeTaskReader(
    reader_data, bind_data, global_columns, global_column_ids, table_filters,
    context, gstate, metadata.GetSchemas(), metadata.mappings,
    multi_file_list.ProcessDeletes(*task), task->partition_constants);
}

ReaderInitializeType IcebergMultiFileReader::InitializeTaskReader(
  MultiFileReaderData& reader_data, const MultiFileBindData& bind_data,
  const std::vector<MultiFileColumnDefinition>& global_columns,
  const std::vector<ColumnIndex>& global_column_ids,
  optional_ptr<TableFilterSet> table_filters, ClientContext& context,
  MultiFileGlobalState& gstate, const IcebergTableMetadataSchemas& schemas,
  std::span<const IcebergFieldMapping> mappings, IcebergDeletePlan delete_plan,
  const irs::containers::FlatHashMap<int32_t, Value>& partition_constants) {
  auto& iceberg_state = downCast<IcebergMultiFileReaderGlobalState>(
    *gstate.multi_file_reader_state);
  auto file_id = reader_data.reader->file_list_idx.GetIndex();

  //! Make a copy of the global columns+column_ids, if we have equality deletes
  //! we will add columns to this This is done so CreateMapping treats these
  //! columns as required for the current file, and sets up
  //! local_column_ids+expressions for these columns.
  auto scan_columns = global_columns;
  auto scan_column_ids = ColumnsToRead(bind_data, global_column_ids);
  auto read_columns = AddEqualityDeleteColumns(
    schemas, delete_plan.equality_deletes, scan_columns, scan_column_ids,
    reader_data, context);

  MultiFileReader::FinalizeBind(
    reader_data, bind_data.file_options, bind_data.reader_bind, scan_columns,
    scan_column_ids, context, gstate.multi_file_reader_state.get());

  auto& reader = *reader_data.reader;
  reader.deletion_filter = std::move(delete_plan.positional_deletes);

  auto& local_columns = reader_data.reader->columns;
  if (!mappings.empty() && !HasFieldIds(local_columns)) {
    auto& root = mappings[0];
    for (auto& local_column : local_columns) {
      ApplyFieldMapping(local_column, mappings, root.field_mapping_indexes,
                        context);
    }
  }
  irs::containers::FlatHashSet<int32_t> known_fields;
  if (!partition_constants.empty() || !read_columns.empty()) {
    CollectFieldIds(local_columns, known_fields);
  }
  ApplyPartitionConstants(partition_constants, known_fields, schemas,
                          reader_data, scan_columns, scan_column_ids);
  for (const auto& [field, value] : partition_constants) {
    known_fields.insert(field);
  }
  auto equality_delete_state = std::make_unique<IcebergEqualityDeleteReadState>(
    std::move(read_columns), known_fields);

  std::vector<bool> accelerated_files;
  if (Settings::Get<IcebergEqualityDeleteFastFilterSetting>(context)) {
    auto built = iceberg_state.GetOrCreateEqualityDeleteFastFilter(
      delete_plan.equality_deletes, *equality_delete_state, context,
      BufferAllocator::Get(context));
    if (!delete_plan.equality_deletes.empty()) {
      idx_t accelerated_count = 0;
      for (auto accelerated : built.accelerated_files) {
        accelerated_count += accelerated;
      }
      DUCKDB_LOG(
        context, IcebergLogType,
        "Accelerated %llu of %llu equality-delete files using a hash filter",
        accelerated_count, delete_plan.equality_deletes.size());
    }
    equality_delete_state->fast_filter = std::move(built.filter);
    accelerated_files = std::move(built.accelerated_files);
  }
  equality_delete_state->expression = CreateEqualityDeleteExpression(
    delete_plan.equality_deletes, *equality_delete_state, accelerated_files);
  iceberg_state.CacheEqualityDeleteReadState(file_id,
                                             std::move(equality_delete_state));

  return CreateMapping(context, reader_data, scan_columns, scan_column_ids,
                       table_filters, gstate.file_list, bind_data.reader_bind,
                       bind_data.virtual_columns);
}

void IcebergMultiFileReader::FinalizeBind(
  MultiFileReaderData& reader_data, const MultiFileOptions& file_options,
  const MultiFileReaderBindData& options,
  std::span<const MultiFileColumnDefinition> global_columns,
  std::span<const ColumnIndex> global_column_ids, ClientContext& context,
  optional_ptr<MultiFileReaderGlobalState> global_state) {
  throw InternalException(
    "IcebergMultiFileReader::FinalizeBind is unreachable");
}

std::unique_ptr<Expression>
IcebergMultiFileReader::CreateEqualityDeleteExpression(
  std::span<const std::reference_wrapper<const IcebergEqualityDeleteFile>>
    delete_files,
  const IcebergEqualityDeleteReadState& read_state,
  const std::vector<bool>& accelerated_files) {
  if (delete_files.empty()) {
    return nullptr;
  }

  //! Create a big CONJUNCTION_AND of all the rows, illustrative example:
  //! WHERE
  //! (col1 != 'A' OR col2 != 'B') AND
  //! (col1 != 'C' OR col2 != 'D') AND
  //! (col1 != 'X' OR col2 != 'Y') AND
  //! (col1 != 'Z' OR col2 != 'W')

  std::vector<std::unique_ptr<Expression>> rows;
  for (idx_t delete_file_idx = 0; delete_file_idx < delete_files.size();
       delete_file_idx++) {
    if (delete_file_idx < accelerated_files.size() &&
        accelerated_files[delete_file_idx]) {
      continue;
    }
    auto& delete_file_ref = delete_files[delete_file_idx];
    auto& delete_file = delete_file_ref.get();
    auto& equality_values = delete_file.equality_values;
    if (equality_values.size() == 0) {
      continue;
    }
    auto& equality_ids = delete_file.equality_ids;
    if (equality_values.ColumnCount() != equality_ids.size()) {
      throw InvalidConfigurationException(
        "Equality delete file contains an unexpected number of columns");
    }
    auto row_count = equality_values.size();
    irs::containers::ReserveMore(rows, row_count);
    for (idx_t row_index = 0; row_index < row_count; row_index++) {
      std::vector<std::unique_ptr<Expression>> equalities;
      for (idx_t column_index = 0; column_index < equality_ids.size();
           column_index++) {
        auto field_id = equality_ids[column_index];
        auto constant = equality_values.GetValue(column_index, row_index);

        auto state_entry = read_state.field_indexes.find(field_id);
        if (state_entry == read_state.field_indexes.end()) {
          //! A field absent from the data file is NULL for equality-delete
          //! matching, regardless of its Iceberg initial default.
          equalities.push_back(std::make_unique<BoundConstantExpression>(
            Value::BOOLEAN(!constant.IsNull())));
          continue;
        }
        auto equality_column_index = state_entry->second;
        auto& column = read_state.columns[equality_column_index];
        auto bound_ref = std::make_unique<BoundReferenceExpression>(
          column.type, equality_column_index);
        auto key =
          BoundCastExpression::TryInvertConstant(column.type, constant);
        if (!key) {
          equalities.push_back(
            std::make_unique<BoundConstantExpression>(Value::BOOLEAN(true)));
        } else if (!key->IsNull()) {
          equalities.push_back(BoundComparisonExpression::Create(
            ExpressionType::COMPARE_DISTINCT_FROM, std::move(bound_ref),
            std::make_unique<BoundConstantExpression>(std::move(*key))));
        } else {
          auto is_not_null = std::make_unique<BoundOperatorExpression>(
            ExpressionType::OPERATOR_IS_NOT_NULL, LogicalType::BOOLEAN);
          is_not_null->GetChildrenMutable().push_back(std::move(bound_ref));
          equalities.push_back(std::move(is_not_null));
        }
      }

      std::unique_ptr<Expression> filter;
      D_ASSERT(!equalities.empty());
      if (equalities.size() > 1) {
        auto conjunction_or = std::make_unique<BoundConjunctionExpression>(
          ExpressionType::CONJUNCTION_OR);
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
    auto conjunction_and = std::make_unique<BoundConjunctionExpression>(
      ExpressionType::CONJUNCTION_AND);
    conjunction_and->GetChildrenMutable() = std::move(rows);
    equality_delete_filter = std::move(conjunction_and);
  }
  return equality_delete_filter;
}

void IcebergMultiFileReader::FinalizeChunk(
  ClientContext& context, const MultiFileBindData& bind_data,
  BaseFileReader& reader, const MultiFileReaderData& reader_data,
  DataChunk& input_chunk, DataChunk& output_chunk, ExpressionExecutor& executor,
  optional_ptr<MultiFileReaderGlobalState> global_state) {
  D_ASSERT(global_state);
  auto& iceberg_state =
    downCast<IcebergMultiFileReaderGlobalState>(*global_state);

  //! Base class finalization first
  MultiFileReader::FinalizeChunk(context, bind_data, reader, reader_data,
                                 input_chunk, output_chunk, executor,
                                 global_state);

  auto file_id = reader.file_list_idx.GetIndex();
  auto& equality_delete_state =
    iceberg_state.GetEqualityDeleteReadState(file_id);
  auto equality_delete_expression = equality_delete_state.expression.get();
  if (equality_delete_expression || equality_delete_state.fast_filter) {
    ExpressionExecutor equality_delete_executor(context);
    for (auto& column : equality_delete_state.columns) {
      D_ASSERT(column.expression_index < reader_data.expressions.size());
      equality_delete_executor.AddExpression(
        *reader_data.expressions[column.expression_index]);
    }
    DataChunk equality_delete_chunk;
    equality_delete_chunk.Initialize(context, equality_delete_state.types);
    equality_delete_executor.Execute(input_chunk, equality_delete_chunk);

    auto input_count = equality_delete_chunk.size();
    auto sel_vec = SelectionVector::Incremental(input_count);
    idx_t result_count = input_count;
    if (equality_delete_expression) {
      ExpressionExecutor filter_executor(context, *equality_delete_expression);
      result_count =
        filter_executor.SelectExpression(equality_delete_chunk, sel_vec);
    }
    if (equality_delete_state.fast_filter) {
      result_count = equality_delete_state.fast_filter->Filter(
        equality_delete_chunk, sel_vec, result_count);
    }
    output_chunk.Slice(sel_vec, result_count);
  }
}

bool IcebergMultiFileReader::ParseOption(const Identifier& key,
                                         const Value& val,
                                         MultiFileOptions& options,
                                         ClientContext& context) {
  return IcebergOptions::Takes(key) ||
         MultiFileReader::ParseOption(key, val, options, context);
}

static std::unique_ptr<Expression> ConstructVirtualRowIdExpression(
  ClientContext& context, const LogicalType& type, const Value& val,
  idx_t local_idx) {
  std::vector<std::unique_ptr<Expression>> children;
  children.push_back(std::make_unique<BoundConstantExpression>(val));
  children.push_back(
    std::make_unique<BoundReferenceExpression>(type, local_idx));
  return BindBuiltinScalarExpression(context, "+", std::move(children));
}

MultiFileReaderVirtualColumnBinding
IcebergMultiFileReader::GetVirtualColumnExpression(
  ClientContext& context, MultiFileReaderData& reader_data,
  std::span<const MultiFileColumnDefinition> local_columns,
  const idx_t column_id, const LogicalType& type,
  MultiFileLocalIndex local_idx) {
  if (column_id == COLUMN_IDENTIFIER_ROW_ID) {
    // row id column
    // this is computed as row_id_start + file_row_number OR read from the file
    // first check if the row id is explicitly defined in this file
    // get the row id start for this file
    if (!reader_data.file_to_be_opened.extended_info) {
      throw InternalException(
        "Extended info not found for reading row id column");
    }
    auto& options = reader_data.file_to_be_opened.extended_info->options;
    auto entry = options.find("first_row_id");
    if (entry == options.end()) {
      return MultiFileReaderVirtualColumnBinding(Value(LogicalType::BIGINT));
    }
    for (idx_t i = 0; i < local_columns.size(); i++) {
      auto& col = local_columns[i];
      if (col.identifier.IsNull()) {
        continue;
      }
      if (col.identifier.GetValue<int32_t>() ==
          MultiFileReader::ROW_ID_FIELD_ID) {
        auto computed_row_id = ConstructVirtualRowIdExpression(
          context, type, entry->second, local_idx.GetIndex() + 1);
        // Create COALESCE(_row_id, computed_row_id)
        auto coalesce_expr = std::make_unique<BoundOperatorExpression>(
          ExpressionType::OPERATOR_COALESCE, type);
        auto file_row_id = std::make_unique<BoundReferenceExpression>(
          type, local_idx.GetIndex());
        coalesce_expr->GetChildrenMutable().push_back(std::move(file_row_id));
        coalesce_expr->GetChildrenMutable().push_back(
          std::move(computed_row_id));

        std::vector<idx_t> column_ids;
        column_ids.push_back(i);
        column_ids.push_back(
          MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER);
        return MultiFileReaderVirtualColumnBinding(std::move(coalesce_expr),
                                                   std::move(column_ids));
      }
    }

    std::vector<idx_t> column_ids;
    column_ids.push_back(MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER);
    return MultiFileReaderVirtualColumnBinding(
      ConstructVirtualRowIdExpression(context, type, entry->second,
                                      local_idx.GetIndex()),
      std::move(column_ids));
  }
  if (column_id == COLUMN_IDENTIFIER_LAST_SEQUENCE_NUMBER) {
    // get the row id start for this file
    if (!reader_data.file_to_be_opened.extended_info) {
      throw InternalException("Missing extended info for data file");
    }
    auto& options = reader_data.file_to_be_opened.extended_info->options;
    if (!options.contains("first_row_id")) {
      return MultiFileReaderVirtualColumnBinding(Value(LogicalType::BIGINT));
    }
    auto entry = options.find("sequence_number");
    for (idx_t i = 0; i < local_columns.size(); i++) {
      auto& col = local_columns[i];
      if (col.identifier.IsNull()) {
        continue;
      }
      if (col.identifier.GetValue<int32_t>() ==
          MultiFileReader::LAST_UPDATED_SEQUENCE_NUMBER_ID) {
        if (entry == options.end()) {
          //! There is no parent 'sequence_number' to inherit, simply reference
          //! the existing column
          return MultiFileReaderVirtualColumnBinding(
            *last_updated_sequence_number_column.get());
        }
        auto computed_sequence_number =
          std::make_unique<BoundConstantExpression>(entry->second);
        // Create COALESCE(_last_updated_sequence_number,
        // computed_sequence_number)
        auto coalesce_expr = std::make_unique<BoundOperatorExpression>(
          ExpressionType::OPERATOR_COALESCE, type);
        auto sequence_number = std::make_unique<BoundReferenceExpression>(
          type, local_idx.GetIndex());
        coalesce_expr->GetChildrenMutable().push_back(
          std::move(sequence_number));
        coalesce_expr->GetChildrenMutable().push_back(
          std::move(computed_sequence_number));

        std::vector<idx_t> column_ids;
        column_ids.push_back(i);
        return MultiFileReaderVirtualColumnBinding(std::move(coalesce_expr),
                                                   std::move(column_ids));
      }
    }
    if (entry == options.end()) {
      return MultiFileReaderVirtualColumnBinding(Value(LogicalType::BIGINT));
    }
    return MultiFileReaderVirtualColumnBinding(entry->second);
  }
  return MultiFileReader::GetVirtualColumnExpression(
    context, reader_data, local_columns, column_id, type, local_idx);
}

std::vector<PartitionStatistics>
IcebergMultiFileReader::IcebergGetPartitionStats(
  ClientContext& context, GetPartitionStatsInput& input) {
  auto& bind_data = downCast<MultiFileBindData>(*input.bind_data);
  std::vector<PartitionStatistics> result;
  auto& multi_file_list = downCast<IcebergMultiFileList>(*bind_data.file_list);
  auto& scan_planner = multi_file_list.GetScanPlanner();
  scan_planner.GetStatistics(result);
  return result;
}

}  // namespace duckdb
