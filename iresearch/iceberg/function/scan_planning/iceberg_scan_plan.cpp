////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include <absl/container/btree_map.h>
#include <absl/strings/str_cat.h>

#include <cstdint>
#include <memory>
#include <optional>
#include <utility>
#include <vector>

#include "iresearch/iceberg/catalog/iceberg_names.hpp"
#include "iresearch/iceberg/core/metadata/partition/iceberg_partition_constants.hpp"
#include "iresearch/iceberg/function/iceberg_functions.hpp"
#include "iresearch/iceberg/function/iceberg_listing.hpp"
#include "iresearch/iceberg/function/scan_planning/iceberg_row_filter.hpp"
#include "iresearch/iceberg/function/scan_planning/iceberg_scan_task_codec.hpp"
#include "iresearch/iceberg/iceberg_options.hpp"
#include "iresearch/iceberg/planning/scan_plan/iceberg_scan_planner.hpp"
#include "iresearch/planner/filter/expression_filter.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {
namespace {

constexpr const char* kRowFilter = "row_filter";
constexpr const char* kSequenceNumbers = "produce_sequence_number";

struct ScanPlanData final : TableFunctionData {
  std::shared_ptr<const IcebergScanInfo> scan;
  LogicalType partition_type;
  Value row_filter{LogicalType::VARCHAR};
  std::unique_ptr<Expression> filter;
  bool sequence_numbers = false;
};

struct ScanPlanState final : GlobalTableFunctionState {
  ScanPlanState(ClientContext& context, const ScanPlanData& data)
    : planner{std::make_unique<IcebergScanPlanner>(context, data.scan)},
      metadata{JsonToVariant(context, data.scan->metadata.ToJSON())} {
    metadata.SetVectorType(VectorType::CONSTANT_VECTOR);
    if (!data.sequence_numbers) {
      planner->NoteReadColumns({});
    }
    if (data.filter) {
      planner = planner->CreateView(FiltersFrom(context, data));
    }
  }

  static std::unique_ptr<GlobalTableFunctionState> Init(
    ClientContext& context, TableFunctionInitInput& input) {
    return std::make_unique<ScanPlanState>(
      context, downCast<ScanPlanData>(*input.bind_data));
  }

  IcebergTableFilters FiltersFrom(ClientContext& context,
                                  const ScanPlanData& data) {
    std::vector<ColumnIndex> columns;
    const auto width = data.scan->schema.columns.size();
    columns.reserve(width);
    for (idx_t i = 0; i != width; ++i) {
      columns.emplace_back(i);
    }
    auto given =
      IcebergRowFilter::TableFilters(context, *data.filter, columns, done);
    IcebergTableFilters filters;
    for (auto& entry : given) {
      filters.PushFilter(columns[entry.GetIndex().GetIndex()],
                         ExpressionFilter::GetExpressionFilter(
                           entry.Filter(), "iceberg_scan_plan")
                           .Copy());
    }
    return filters;
  }

  std::unique_ptr<IcebergScanPlanner> planner;
  Vector metadata;
  idx_t file = 0;
  bool done = false;
};

LogicalType PartitionTypeOf(const IcebergScanInfo& scan) {
  absl::btree_map<uint64_t, LogicalType> sources;
  for (const auto& [id, spec] : scan.metadata.partition_specs) {
    for (const auto& field : spec.fields) {
      if (field.transform != IcebergTransformType::IDENTITY) {
        continue;
      }
      if (auto type = IcebergPartitionConstants::GetType(
            field.source_id, scan.schema, scan.metadata.GetSchemas())) {
        sources.emplace(field.source_id, std::move(*type));
      }
    }
  }
  child_list_t<LogicalType> fields;
  fields.reserve(sources.size());
  for (auto& [id, type] : sources) {
    fields.emplace_back(absl::StrCat(id), std::move(type));
  }
  return LogicalType::STRUCT(std::move(fields));
}

std::unique_ptr<FunctionData> Bind(ClientContext& context,
                                   TableFunctionBindInput& input,
                                   std::vector<LogicalType>& types,
                                   std::vector<Identifier>& names) {
  const auto& options = input.named_parameters;
  for (const auto& [name, value] : options) {
    if (value.IsNull()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
        ERR_MSG("iceberg_scan_plan ",
                IcebergOptions::Takes(name) ? "snapshot arguments" : name,
                " cannot be NULL"));
    }
  }
  auto data = std::make_unique<ScanPlanData>();
  data->scan = sdb::remote::NamedScan(
    context, input, sdb::remote::NameIn(input), IcebergOptions{options});
  const auto& scan = *data->scan;
  data->partition_type = PartitionTypeOf(scan);
  const auto schema = IcebergScanTaskCodec::SchemaType(scan.schema);
  if (const auto it = options.find(kSequenceNumbers); it != options.end()) {
    data->sequence_numbers = BooleanValue::Get(it->second);
  }
  if (const auto it = options.find(kRowFilter); it != options.end()) {
    data->row_filter = it->second;
    data->filter = IcebergRowFilter::Bind(
      context, StringValue::Get(data->row_filter), schema);
  }
  auto columns = IcebergScanTaskCodec::Columns(data->partition_type, schema,
                                               scan.options.allow_moved_paths);
  irs::containers::ReserveMore(names, columns.size());
  irs::containers::ReserveMore(types, columns.size());
  for (auto& [name, type] : columns) {
    names.push_back(std::move(name));
    types.push_back(std::move(type));
  }
  return data;
}

void Scan(ClientContext&, TableFunctionInput& input, DataChunk& output) {
  const auto& data = downCast<ScanPlanData>(*input.bind_data);
  auto& state = downCast<ScanPlanState>(*input.global_state);
  if (state.done) {
    return;
  }
  const auto& scan = *data.scan;
  idx_t count = 0;
  for (; count < STANDARD_VECTOR_SIZE; ++count, ++state.file) {
    auto task = state.planner->GetScanTask(state.file);
    if (!task) {
      state.done = true;
      break;
    }
    if (!data.sequence_numbers) {
      task->sequence_number = std::nullopt;
    }
    if (scan.options.allow_moved_paths) {
      output.data[IcebergScanTaskCodec::ORIGINAL_FILE_PATH].SetValue(
        count, Value{task->original_file_path});
    }
    IcebergScanTaskCodec::WriteTask(*task, output, count);
  }
  output.data[IcebergScanTaskCodec::ROW_FILTER].Reference(data.row_filter,
                                                          count_t{count});
  const auto snapshot = scan.snapshot_info.snapshot;
  IcebergScanTaskCodec::WriteContext(
    output, count, snapshot ? snapshot->snapshot_id : std::nullopt,
    scan.snapshot_info.schema_id, state.metadata);
}

}  // namespace

void AddIcebergScanPlan(BuiltinFunctions& loader) {
  TableFunction function{"iceberg_scan_plan", ListedTableSignature(true), Scan,
                         Bind, ScanPlanState::Init};
  function.GetSignature().ExtendTypedKwargs([](TypedKwargs& options) {
    options.Add(kRowFilter, LogicalType::VARCHAR)
      .Add(kSequenceNumbers, LogicalType::BOOLEAN);
  });
  loader.AddFunction(std::move(function));
}

}  // namespace duckdb
