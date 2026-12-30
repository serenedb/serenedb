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

#include "server/formats/multi_file/union_by_name.hpp"

#include "iresearch/parallel/parallel_for.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "server/catalog/role_capability.hpp"
#include "server/formats/multi_file/table_function.hpp"
#include "server/session/connection_context.hpp"

namespace duckdb {

irs::TrackedVector<std::shared_ptr<BaseUnionData>> UnionByName::UnionCols(
  ClientContext& context, std::span<const OpenFileInfo> files,
  std::vector<LogicalType>& union_col_types,
  std::vector<Identifier>& union_col_names,
  TableFunctionFileReaderOptions& options, MultiFileOptions& file_options,
  MultiFileReader& multi_file_reader,
  TableFunctionMultiFileWrapper& interface) {
  irs::TrackedVector<std::shared_ptr<BaseUnionData>> union_readers;
  union_readers.resize(files.size());
  for (auto& file : files) {
    sdb::ConnectionContext::Get(context).CheckFileAccess(
      file.path, RoleCapability::ReadServerFiles);
  }

  irs::ParallelFor(context, files.size(), [&](size_t file_idx) {
    union_readers[file_idx] = multi_file_reader
                                .CreateReader(context, files[file_idx], options,
                                              file_options, interface)
                                ->GetUnionData(file_idx);
  });

  // now combine the result schemas
  interface.CombineSchemas(context, union_readers, file_options,
                           union_col_types, union_col_names);
  return union_readers;
}

}  // namespace duckdb
