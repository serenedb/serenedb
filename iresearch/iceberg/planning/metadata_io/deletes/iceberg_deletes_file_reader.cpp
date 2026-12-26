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

#include "iresearch/iceberg/planning/metadata_io/deletes/iceberg_deletes_file_reader.hpp"
#include "iresearch/utils/down_cast.hpp"

#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

IcebergDeleteFileReader::IcebergDeleteFileReader(
  std::shared_ptr<TableFunctionInfo> function_info)
  : function_info(function_info) {}

std::unique_ptr<MultiFileReader> IcebergDeleteFileReader::CreateInstance(
  const BoundTableFunction& table) {
  return std::make_unique<IcebergDeleteFileReader>(table.function_info);
}

std::shared_ptr<MultiFileList> IcebergDeleteFileReader::CreateFileList(
  ClientContext& context, const std::vector<std::string>& paths,
  const FileGlobInput& glob_input) {
  if (!function_info) {
    throw NotImplementedException(
      "IcebergDeleteFileReader must be called with function info");
  }
  auto& iceberg_delete_function_info =
    downCast<IcebergDeleteScanInfo>(*function_info);
  if (paths.size() != iceberg_delete_function_info.file_infos.size()) {
    throw InternalException(
      "Iceberg delete scan received %llu paths but %llu open-file entries",
      paths.size(), iceberg_delete_function_info.file_infos.size());
  }
  auto open_files = iceberg_delete_function_info.file_infos;
  auto res = std::make_unique<SimpleMultiFileList>(std::move(open_files));
  return std::move(res);
}

bool IcebergDeleteFileReader::Bind(MultiFileOptions& options,
                                   MultiFileList& files,
                                   std::vector<LogicalType>& return_types,
                                   std::vector<Identifier>& names,
                                   MultiFileReaderBindData& bind_data) {
  if (!function_info) {
    throw NotImplementedException(
      "IcebergDeleteFileReader must be called with function info");
  }
  auto& scan_info = downCast<IcebergDeleteScanInfo>(*function_info);
  if (scan_info.schema.empty()) {
    throw InternalException("Iceberg delete scan requires a global schema");
  }

  irs::containers::ReserveMore(names, scan_info.schema.size());
  irs::containers::ReserveMore(return_types, scan_info.schema.size());
  for (auto& column : scan_info.schema) {
    return_types.push_back(column.type);
    names.push_back(column.name);
  }
  bind_data.schema = scan_info.schema;
  bind_data.mapping = MultiFileColumnMappingMode::BY_FIELD_ID;
  return true;
}

}  // namespace duckdb
