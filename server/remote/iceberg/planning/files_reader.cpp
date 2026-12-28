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

#include "server/remote/iceberg/planning/files_reader.hpp"

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/formats/multi_file/states.hpp"

namespace sdb::connector {

std::unique_ptr<duckdb::MultiFileReader> IcebergFilesReader::Create(
  const duckdb::BoundTableFunction& function) {
  return std::make_unique<IcebergFilesReader>(function.function_info);
}

bool IcebergFilesReader::Bind(duckdb::MultiFileOptions&, duckdb::MultiFileList&,
                              std::vector<duckdb::LogicalType>& types,
                              std::vector<duckdb::Identifier>& names,
                              duckdb::MultiFileReaderBindData& bind) {
  bind.schema = irs::utils::downCast<IcebergFilesInfo>(*function_info).columns;
  bind.mapping = duckdb::MultiFileColumnMappingMode::BY_FIELD_ID;
  types.reserve(bind.schema.size());
  names.reserve(bind.schema.size());
  for (const auto& column : bind.schema) {
    types.push_back(column.type);
    names.push_back(column.name);
  }
  return true;
}

duckdb::ReaderInitializeType IcebergFilesReader::InitializeReader(
  duckdb::MultiFileReaderData& reader_data,
  const duckdb::MultiFileBindData& bind,
  const std::vector<duckdb::MultiFileColumnDefinition>& columns,
  const std::vector<duckdb::ColumnIndex>& column_ids,
  duckdb::optional_ptr<duckdb::TableFilterSet> filters,
  duckdb::ClientContext& context, duckdb::MultiFileGlobalState& state) {
  const auto& info = irs::utils::downCast<IcebergFilesInfo>(*function_info);
  const auto file = reader_data.reader->file_list_idx.GetIndex();
  return InitializeTaskReader(reader_data, bind, columns, column_ids, filters,
                              context, state, {}, info.name_mappings, {},
                              info.files[file]->partition_constants);
}

}  // namespace sdb::connector
