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

#include "server/formats/avro/read_avro.hpp"

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/icu/utf8_validation.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/formats/avro/reader.hpp"
#include "server/formats/multi_file/reader.hpp"
#include "server/formats/multi_file/single_file.hpp"
#include "server/formats/multi_file/table_function.hpp"
#include "server/function/set.hpp"
#include "server/function/table_function.hpp"

namespace duckdb {
namespace {

using AvroFileFunctions = RowScanFunctions<AvroReader, AvroReaderGlobal>;

struct ReadSingleAvroFileData : public TableFunctionData {
  OpenFileInfo file;
  AvroSchema schema;
  bool seekable = false;
  Utf8Validation utf8_validation = Utf8Validation::STRICT_UTF8;
  idx_t file_size = 0;
  idx_t schema_columns = 0;
  OpenedAtBind<std::shared_ptr<AvroSource>> source;
};

std::vector<MultiFileColumnDefinition> AvroColumns(const AvroSchema& schema) {
  auto root = AvroType::TransformAvroType(schema.root_name, schema.type);
  if (root.type.id() == LogicalTypeId::STRUCT) {
    return std::move(root.children);
  }
  std::vector<MultiFileColumnDefinition> columns;
  columns.push_back(std::move(root));
  return columns;
}

std::unique_ptr<FunctionData> ReadSingleAvroFileBind(
  ClientContext& context, TableFunctionBindInput& input,
  std::vector<LogicalType>& return_types, std::vector<Identifier>& names) {
  auto& file_input = TableFunctionFileBindInput::Get(input);
  auto result = std::make_unique<ReadSingleAvroFileData>();
  result->file = TableFunctionFileBindInput::GetFile(context, input);
  result->utf8_validation =
    TableFunctionFileBindInput::GetUtf8Validation(input);
  std::shared_ptr<AvroSource> source;
  if (file_input.file_bind_data) {
    source = downCast<ReadSingleAvroFileData>(*file_input.file_bind_data)
               .source.Take();
  }
  if (!source) {
    source = std::make_shared<AvroSource>(context, result->file);
  }
  result->schema = ParseAvroSchema(source->header.schema);
  auto columns = AvroColumns(result->schema);
  irs::containers::ReserveMore(names, columns.size());
  irs::containers::ReserveMore(return_types, columns.size());
  for (auto& column : columns) {
    names.push_back(column.name);
    return_types.push_back(column.type);
  }
  if (input.file_info) {
    for (auto& entry : source->header.metadata) {
      input.file_info->metadata.insert(
        entry.key,
        irs::utf8_utils::IsValid(entry.value.c_str(), entry.value.size())
          ? Value(entry.value)
          : Value::BLOB_RAW(entry.value));
    }
    input.file_info->columns = std::move(columns);
  }
  result->seekable = !source->Stream();
  result->file_size = source->FileSize();
  result->schema_columns = names.size();
  if (!file_input.schema_only || !source->CanReopen()) {
    result->source.Set(std::move(source));
  }
  return std::move(result);
}

std::unique_ptr<GlobalTableFunctionState> ReadSingleAvroFileInitGlobal(
  ClientContext& context, TableFunctionInitInput& input) {
  auto& data = downCast<ReadSingleAvroFileData>(*input.bind_data);
  auto& file_input = TableFunctionFileInitInput::Get(input);
  auto result = std::make_unique<AvroFileFunctions::GlobalState>();
  if (input.CanRemoveFilterColumns()) {
    auto file_columns = AvroColumns(data.schema);
    std::vector<LogicalType> types;
    types.reserve(file_columns.size());
    for (auto& column : file_columns) {
      types.push_back(std::move(column.type));
    }
    result->projection = ScanProjection(input, types);
  }
  AvroReaderColumns columns;
  for (idx_t col_idx = 0; col_idx < input.column_indexes.size(); col_idx++) {
    const auto col_id = input.column_indexes[col_idx].GetPrimaryIndex();
    const auto virtual_id = file_input.VirtualColumn(col_id);
    if (virtual_id == DConstants::INVALID_INDEX) {
      columns.reads.push_back(AvroReaderColumn{col_id, col_idx});
    } else if (virtual_id ==
               MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER) {
      columns.file_row_number = col_idx;
    }
  }
  columns.filters = input.filters.get();
  columns.utf8_validation = data.utf8_validation;
  auto source = data.source.Take();
  if (!source) {
    source = std::make_shared<AvroSource>(context, data.file);
  }
  result->global = std::make_unique<AvroReaderGlobal>(
    context, source, data.schema.type, std::move(columns));
  source->ReadInOrder();
  return std::move(result);
}

bool ReadSingleAvroFileSupportsLookup(
  optional_ptr<const FunctionData> bind_data) {
  return bind_data && downCast<ReadSingleAvroFileData>(*bind_data).seekable;
}

}  // namespace

TableFunction ReadAvro::GetSingleFileFunction() {
  TableFunction function(
    "read_single_avro_file",
    FunctionSignature().AddPositionalOnly("path", LogicalType::VARCHAR),
    AvroFileFunctions::Scan, ReadSingleAvroFileBind,
    ReadSingleAvroFileInitGlobal, AvroFileFunctions::InitLocal);
  function.GetSignature().WithTypedKwargs("options", [](TypedKwargs& options) {
    options.Add("utf8_validation", LogicalType::VARCHAR)
      .Add("file_compression", LogicalType::VARCHAR);
  });
  function.table_scan_progress = AvroFileFunctions::Progress;
  function.cardinality = [](ClientContext&, const FunctionData* bind_data) {
    auto& data = downCast<ReadSingleAvroFileData>(*bind_data);
    return EstimateRows(data.file_size,
                        std::max<idx_t>(data.schema_columns, 1) * 5);
  };
  function.get_virtual_columns = MultiFileReader::FileRowNumberColumns;
  function.projection_pushdown = true;
  function.filter_pushdown = true;
  function.filter_prune = true;
  return function;
}

TableFunctionMultiFileSettings ReadAvro::GetMultiFileSettings() {
  TableFunctionMultiFileSettings settings;
  settings.reader_type = "Avro";
  settings.claim_batch = AvroFileFunctions::ClaimBatch;
  settings.finish_batch = AvroFileFunctions::FinishBatch;
  settings.lookup = AvroFileFunctions::Lookup;
  settings.supports_lookup = ReadSingleAvroFileSupportsLookup;
  settings.row_storage = true;
  settings.row_id_names = {"file_index", "file_row_number"};
  return settings;
}

TableFunctionSet ReadAvro::GetFunctionSet() {
  auto function = TableFunctionMultiFileWrapper::CreateFunction(
    GetSingleFileFunction(), "read_avro", GetMultiFileSettings(),
    TableFunctionMultiFileWrapper::MultiFileBindFormat<ReadAvro>);
  return MultiFileReader::CreateFunctionSet(std::move(function));
}

}  // namespace duckdb
