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

#include <absl/algorithm/container.h>

#include "iresearch/parallel/task_executor.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/containers/find.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/helper.hpp"
#include "server/formats/json/engine.hpp"
#include "server/formats/json/scan.hpp"
#include "server/formats/multi_file/reader.hpp"
#include "server/function/scalar/json/functions.hpp"
#include "server/function/scalar/json/structure.hpp"
#include "server/function/scalar/json/transform.hpp"

namespace duckdb {

struct AutoDetectState {
  AutoDetectState(ClientContext& context_p, JSONScanData& json_data_p,
                  std::span<const OpenFileInfo> files,
                  std::span<std::shared_ptr<JsonSource>> sampled_sources_p)
    : context(context_p),
      json_data(json_data_p),
      files(files),
      sampled_sources(sampled_sources_p),
      files_scanned(0),
      tuples_scanned(0),
      bytes_scanned(0),
      total_file_size(0) {}

  ClientContext& context;
  JSONScanData& json_data;
  std::span<const OpenFileInfo> files;
  std::span<std::shared_ptr<JsonSource>> sampled_sources;
  std::atomic<idx_t> files_scanned;
  std::atomic<idx_t> tuples_scanned;
  std::atomic<idx_t> bytes_scanned;
  std::atomic<idx_t> total_file_size;
  std::atomic<bool> saw_every_record = true;
};

class JSONSchemaTask : public BaseExecutorTask {
 public:
  JSONSchemaTask(TaskExecutor& executor, AutoDetectState& auto_detect_state,
                 JSONStructureNode& node_p, const idx_t file_idx_start_p,
                 const idx_t file_idx_end_p)
    : BaseExecutorTask(executor),
      auto_detect_state(auto_detect_state),
      file_idx_start(file_idx_start_p),
      file_idx_end(file_idx_end_p),
      sample(node_p, BufferAllocator::Get(auto_detect_state.context),
             auto_detect_state.json_data.options,
             *auto_detect_state.json_data.date_format_map) {}

  static void ExecuteInternal(AutoDetectState& auto_detect_state,
                              JSONStructureSample& sample,
                              const idx_t file_idx) {
    auto& context = auto_detect_state.context;
    auto& files = auto_detect_state.files;
    auto& json_data = auto_detect_state.json_data;
    if (auto_detect_state.sampled_sources[file_idx]) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Source for file ", file_idx, " was already created"));
    }
    auto source = std::make_shared<JsonSource>(context, files[file_idx],
                                               json_data.options.compression);
    auto_detect_state.sampled_sources[file_idx] = source;
    idx_t total_tuple_count = 0;
    idx_t total_read_size = 0;

    JsonScanColumns columns;
    JsonScanGlobal global(context, json_data, source, std::move(columns),
                          false);
    JsonScan scan(global);
    const auto file_size = source->FileSize();
    sample.StartFile();
    while (!sample.Full()) {
      idx_t read_size = 0;
      const auto read_count = scan.Sample(sample, read_size);
      if (read_count == 0) {
        break;
      }
      total_read_size += read_size;
      total_tuple_count += read_count;
    }
    if (sample.Full()) {
      auto_detect_state.saw_every_record = false;
    }
    auto_detect_state.total_file_size += file_size;
    auto_detect_state.bytes_scanned += total_read_size;
    auto_detect_state.tuples_scanned += total_tuple_count;
    ++auto_detect_state.files_scanned;
  }

  void ExecuteTask() override {
    for (idx_t file_idx = file_idx_start; file_idx < file_idx_end; file_idx++) {
      ExecuteInternal(auto_detect_state, sample, file_idx);
    }
    sample.Finish();
  }

  std::string TaskType() const override { return "JSONSchemaTask"; }

 private:
  AutoDetectState& auto_detect_state;
  const idx_t file_idx_start;
  const idx_t file_idx_end;
  JSONStructureSample sample;
};

//! A GeoJSON Feature: {"type": "Feature", "geometry": ..., "properties":
//! {...}}, optionally with "id" and "bbox". Only these members are allowed, so
//! that ordinary objects that happen to have a "geometry" are not unnested.
static bool IsGeoJSONFeatureType(const LogicalType& type) {
  if (type.id() != LogicalTypeId::STRUCT) {
    return false;
  }
  bool has_type = false;
  bool has_geometry = false;
  bool has_properties = false;
  for (const auto& child : StructType::GetChildTypes(type)) {
    if (child.first == "type") {
      has_type = true;
    } else if (child.first == "geometry") {
      has_geometry = true;
    } else if (child.first == "properties") {
      has_properties = true;
    } else if (child.first != "id" && child.first != "bbox") {
      return false;
    }
  }
  return has_type && has_geometry && has_properties;
}

//! Flatten a Feature into columns: the geometry and the "id"/"bbox" members
//! come from the Feature itself, and every member of "properties" becomes a
//! column of its own. The Feature's own members are emitted first, so that a
//! property of the same name is the one that gets deduplicated by the usual
//! column name collision handling.
static void UnnestGeoJSONFeature(
  const LogicalType& type, std::vector<LogicalType>& return_types,
  std::vector<Identifier>& names,
  std::vector<JSONFeatureColumn>& feature_columns) {
  const auto add_column = [&](const Identifier& name,
                              const LogicalType& column_type,
                              const bool from_properties, std::string key) {
    names.emplace_back(name);
    return_types.push_back(column_type);
    feature_columns.push_back(
      JSONFeatureColumn{from_properties, std::move(key)});
  };

  optional_ptr<const LogicalType> geometry_type;
  optional_ptr<const LogicalType> id_type;
  optional_ptr<const LogicalType> bbox_type;
  optional_ptr<const LogicalType> properties_type;
  for (const auto& child : StructType::GetChildTypes(type)) {
    if (child.first == "geometry") {
      geometry_type = child.second;
    } else if (child.first == "id") {
      id_type = child.second;
    } else if (child.first == "bbox") {
      bbox_type = child.second;
    } else if (child.first == "properties") {
      properties_type = child.second;
    }
  }
  D_ASSERT(geometry_type && properties_type);

  add_column("geometry", *geometry_type, false, "geometry");
  if (id_type) {
    add_column("id", *id_type, false, "id");
  }
  if (bbox_type) {
    add_column("bbox", *bbox_type, false, "bbox");
  }
  if (properties_type->id() == LogicalTypeId::STRUCT) {
    for (const auto& property : StructType::GetChildTypes(*properties_type)) {
      add_column(property.first, property.second, true,
                 property.first.GetIdentifierName());
    }
  } else {
    // Properties were not inferred as a struct (e.g. they were too
    // heterogeneous and became a MAP), so we cannot give each one its own
    // column - keep them together instead
    add_column("properties", *properties_type, false, "properties");
  }
}

//! COPY ... FROM takes its columns from the target table, so their names decide
//! what is read from the Feature itself and what is looked up in its
//! properties. Only members the Features actually have are bound to the
//! Feature, so that e.g. a column named "id" reads an "id" property when there
//! is no Feature-level id - which is where auto-detection would have found it
//! too. The geometry goes to the column COPY ... TO takes it from: the first
//! spatial one.
static void BindGeoJSONFeatureColumns(
  const LogicalType& type, std::span<const LogicalType> types,
  std::span<const Identifier> names,
  std::vector<JSONFeatureColumn>& feature_columns) {
  const auto has = [](const LogicalType& of, const Identifier& name) {
    return of.id() == LogicalTypeId::STRUCT &&
           absl::c_any_of(
             StructType::GetChildTypes(of),
             [&](const auto& child) { return child.first == name; });
  };
  const auto is_member = [&](const Identifier& name) {
    return (name == "geometry" || name == "id" || name == "bbox") &&
           has(type, name);
  };
  const auto* properties =
    irs::FindIf(StructType::GetChildTypes(type),
                [](const auto& child) { return child.first == "properties"; });
  const auto geometry = [&] -> size_t {
    if (absl::c_none_of(names,
                        [](const auto& name) { return name == "geometry"; })) {
      for (size_t i = 0; i != names.size(); ++i) {
        if (GeoType::IsGeo(types[i]) &&
            !(properties && has(properties->second, names[i]))) {
          return i;
        }
      }
    }
    return names.size();
  }();
  irs::containers::ReserveMore(feature_columns, names.size());
  for (size_t i = 0; i != names.size(); ++i) {
    feature_columns.push_back(
      i == geometry ? JSONFeatureColumn{false, "geometry"}
                    : JSONFeatureColumn{!is_member(names[i]),
                                        names[i].GetIdentifierName()});
  }
}

std::unique_ptr<JSONStructureNode> JSONScan::DetectStructure(
  ClientContext& context, JSONScanData& json_data,
  std::span<const OpenFileInfo> files,
  std::vector<std::shared_ptr<JsonSource>>& sampled_sources) {
  auto& options = json_data.options;
  auto file_count = std::min<idx_t>(options.maximum_sample_files, files.size());
  sampled_sources.resize(files.empty() ? 0 : files.size());

  AutoDetectState auto_detect_state(context, json_data, files, sampled_sources);
  const auto num_threads = TaskScheduler::QueryThreads(context);
  const auto files_per_task = (file_count + num_threads - 1) / num_threads;
  const auto num_tasks = (file_count + files_per_task - 1) / files_per_task;
  std::vector<JSONStructureNode> task_nodes(num_tasks);

  // Same idea as in union_by_name.hpp
  TaskExecutor executor(context);
  for (idx_t task_idx = 0; task_idx < num_tasks; task_idx++) {
    const auto file_idx_start = task_idx * files_per_task;
    const auto file_idx_end =
      std::min(file_idx_start + files_per_task, file_count);
    auto task = std::make_unique<JSONSchemaTask>(executor, auto_detect_state,
                                                 task_nodes[task_idx],
                                                 file_idx_start, file_idx_end);
    executor.ScheduleTask(std::move(task));
  }
  executor.WorkOnTasks();
  json_data.saw_every_record =
    auto_detect_state.saw_every_record && file_count == files.size();

  // Merge task nodes into one
  auto node =
    std::make_unique<JSONStructureNode>(std::move(task_nodes.front()));
  for (const auto& task_node : std::span(task_nodes).subspan(1)) {
    JSONStructure::MergeNodes(*node, task_node);
  }

  // set the max threads/estimated per-file cardinality
  if (auto_detect_state.files_scanned > 0 &&
      auto_detect_state.tuples_scanned > 0) {
    auto average_tuple_size = std::max<idx_t>(
      auto_detect_state.bytes_scanned / auto_detect_state.tuples_scanned, 1);
    json_data.estimated_cardinality_per_file =
      auto_detect_state.total_file_size / average_tuple_size;
    if (auto_detect_state.files_scanned == 1) {
      json_data.max_threads =
        std::max<idx_t>(auto_detect_state.total_file_size /
                          json_data.options.maximum_object_size,
                        1);
    }
  }
  return node;
}

void JSONScan::StructureToColumns(
  ClientContext& context, JSONReaderOptions& options,
  const JSONStructureNode& node, bool saw_every_record,
  std::vector<JSONFeatureColumn>& feature_columns,
  std::vector<LogicalType>& return_types, std::vector<Identifier>& names) {
  // Convert structure to logical type
  auto type = JSONStructure::StructureToType(
    context, node, options.max_depth, options.field_appearance_threshold,
    options.map_inference_threshold, 0,
    saw_every_record ? LogicalType{LogicalTypeId::SQLNULL}
                     : LogicalType::JSON());

  // Auto-detect record type
  if (options.record_type == JSONRecordType::AUTO_DETECT) {
    if (options.geojson.value_or(false) && IsGeoJSONFeatureType(type)) {
      options.record_type = JSONRecordType::FEATURES;
    } else if (type.id() == LogicalTypeId::STRUCT) {
      options.record_type = JSONRecordType::RECORDS;
    } else {
      options.record_type = JSONRecordType::VALUES;
    }
  }

  if (options.record_type == JSONRecordType::FEATURES) {
    if (names.empty()) {
      UnnestGeoJSONFeature(type, return_types, names, feature_columns);
    } else {
      // COPY - we already have names/types, but we still need to know where
      // each of them is read from
      BindGeoJSONFeatureColumns(type, return_types, names, feature_columns);
    }
    return;
  }

  if (!names.empty()) {
    // COPY - we already have names/types
    return;
  }

  // Auto-detect columns
  if (options.record_type == JSONRecordType::RECORDS) {
    if (type.id() == LogicalTypeId::STRUCT) {
      const auto& child_types = StructType::GetChildTypes(type);
      return_types.reserve(child_types.size());
      names.reserve(child_types.size());
      for (auto& child_type : child_types) {
        return_types.push_back(child_type.second);
        names.emplace_back(child_type.first);
      }
    } else {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
        ERR_MSG("json_read expected records, but got non-record JSON "
                "instead.\n Try setting records='auto' or records='false'."));
    }
  } else {
    D_ASSERT(options.record_type == JSONRecordType::VALUES);
    return_types.push_back(type);
    // Newline-delimited bare geometries produce a single GEOMETRY column, which
    // "json" would be a poor name for
    names.emplace_back(type.id() == LogicalTypeId::GEOMETRY ? "geometry"
                                                            : "json");
  }
}

void JSONScan::AutoDetect(
  ClientContext& context, JSONScanData& json_data,
  std::span<const OpenFileInfo> files,
  std::vector<std::shared_ptr<JsonSource>>& sampled_sources,
  std::vector<LogicalType>& return_types, std::vector<Identifier>& names) {
  json_data.record_type_auto_detected =
    json_data.options.record_type == JSONRecordType::AUTO_DETECT;
  const std::shared_ptr<const JSONStructureNode> node =
    DetectStructure(context, json_data, files, sampled_sources);
  StructureToColumns(context, json_data.options, *node,
                     json_data.saw_every_record && !json_data.has_unseen_files,
                     json_data.feature_columns, return_types, names);
  JSONStructure::PreferFittingFormats(node, json_data.date_format_map);
  if (json_data.keep_structure) {
    // keep the structure around so it can be combined with the structures of
    // other files later on
    json_data.structure = node;
  }
}

}  // namespace duckdb
