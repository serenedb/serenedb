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

#include "server/formats/file_metadata.hpp"

#include <absl/strings/match.h>

#include <algorithm>
#include <utility>

#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/formats/multi_file/reader.hpp"

namespace duckdb {
namespace {

struct MetadataData final : TableFunctionData {
  std::vector<OpenFileInfo> files;
  FileDescription::Describe describe;
};

struct MetadataState final : GlobalTableFunctionState {
  idx_t next = 0;
};

std::unique_ptr<FunctionData> BindMetadata(ClientContext& context,
                                           TableFunctionBindInput& input,
                                           std::vector<LogicalType>& types,
                                           std::vector<Identifier>& names) {
  const auto& description = downCast<FileDescription>(*input.info);
  auto data = std::make_unique<MetadataData>();
  data->describe = description.describe;
  const auto files = MultiFileReader::Create(input.table_function)
                       ->CreateFileList(context, input.inputs[0]);
  for (const auto& file : files->Files()) {
    if (absl::EndsWithIgnoreCase(file.path, description.extension)) {
      data->files.push_back(file);
    }
  }
  for (const auto& [name, type] : description.columns) {
    names.push_back(name);
    types.push_back(type);
  }
  return data;
}

void ReadMetadata(ClientContext& context, TableFunctionInput& input,
                  DataChunk& output) {
  const auto& data = downCast<MetadataData>(*input.bind_data);
  auto& state = downCast<MetadataState>(*input.global_state);
  auto& fs = FileSystem::GetFileSystem(context);
  const auto count =
    std::min<idx_t>(STANDARD_VECTOR_SIZE, data.files.size() - state.next);
  for (idx_t row = 0; row != count; ++row) {
    const auto values = data.describe(fs, data.files[state.next + row]);
    for (idx_t column = 0; column != values.size(); ++column) {
      output.data[column].SetValue(row, values[column]);
    }
  }
  state.next += count;
  output.SetChildCardinality(count);
}

}  // namespace

TableFunctionSet FileMetadataFunction(
  const char* name, std::shared_ptr<FileDescription> description) {
  TableFunction function{
    name, FunctionSignature().AddPositionalOnly("files", LogicalType::VARCHAR),
    ReadMetadata, BindMetadata,
    [](ClientContext&,
       TableFunctionInitInput&) -> std::unique_ptr<GlobalTableFunctionState> {
      return std::make_unique<MetadataState>();
    }};
  function.function_info = std::move(description);
  return MultiFileReader::CreateFunctionSet(std::move(function));
}

}  // namespace duckdb
