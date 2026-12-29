////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/common/multi_file/multi_file_reader.hpp"

namespace duckdb {

// Pass the already resolved open-file information to the delete scan.
struct IcebergDeleteScanInfo : public TableFunctionInfo {
 public:
  IcebergDeleteScanInfo(irs::TrackedVector<OpenFileInfo> file_infos,
                        std::vector<MultiFileColumnDefinition> schema)
    : file_infos(std::move(file_infos)), schema(std::move(schema)) {}

 public:
  irs::TrackedVector<OpenFileInfo> file_infos;
  //! Global schema shared by every Parquet file in this positional or equality
  //! delete batch.
  std::vector<MultiFileColumnDefinition> schema;
};

struct IcebergDeleteFileReader : public MultiFileReader {
  IcebergDeleteFileReader(std::shared_ptr<TableFunctionInfo> function_info);

  std::shared_ptr<MultiFileList> CreateFileList(
    ClientContext& context, const std::vector<std::string>& paths,
    const FileGlobInput& glob_input) override;
  bool Bind(MultiFileOptions& options, MultiFileList& files,
            std::vector<LogicalType>& return_types,
            std::vector<Identifier>& names,
            MultiFileReaderBindData& bind_data) override;

  static std::unique_ptr<MultiFileReader> CreateInstance(
    const BoundTableFunction& table);

 public:
  std::shared_ptr<TableFunctionInfo> function_info;
};

}  // namespace duckdb
