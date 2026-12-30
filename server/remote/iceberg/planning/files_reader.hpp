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

#pragma once

#include <memory>
#include <span>
#include <string>
#include <vector>

#include "server/formats/multi_file/data.hpp"
#include "server/function/table_function.hpp"
#include "server/remote/iceberg/planning/multi_file_reader.hpp"
#include "server/storage/file_manifest.hpp"

namespace sdb::connector {

struct IcebergFilesInfo final : duckdb::TableFunctionInfo {
  std::vector<duckdb::MultiFileColumnDefinition> columns;
  std::span<const duckdb::IcebergFieldMapping> name_mappings;
  std::span<const search::FileManifestEntry* const> files;
};

class IcebergFilesReader final : public duckdb::IcebergMultiFileReader {
 public:
  using IcebergMultiFileReader::IcebergMultiFileReader;

  static std::unique_ptr<duckdb::MultiFileReader> Create(
    const duckdb::BoundTableFunction& function) {
    return std::make_unique<IcebergFilesReader>(function.function_info);
  }

  bool Bind(duckdb::MultiFileOptions& options, duckdb::MultiFileList& files,
            std::vector<duckdb::LogicalType>& types,
            std::vector<duckdb::Identifier>& names,
            duckdb::MultiFileReaderBindData& bind) final;

  duckdb::ReaderInitializeType InitializeReader(
    duckdb::MultiFileReaderData& reader_data,
    const duckdb::MultiFileBindData& bind,
    const std::vector<duckdb::MultiFileColumnDefinition>& columns,
    const std::vector<duckdb::ColumnIndex>& column_ids,
    duckdb::optional_ptr<duckdb::TableFilterSet> filters,
    duckdb::ClientContext& context, duckdb::MultiFileGlobalState& state) final;
};

}  // namespace sdb::connector
