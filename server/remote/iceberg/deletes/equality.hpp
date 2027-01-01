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

#pragma once

#include "iresearch/utils/typedefs.hpp"
#include "iresearch/vector/data_chunk.hpp"

namespace duckdb {

struct IcebergEqualityDeleteFile {
 public:
  IcebergEqualityDeleteFile(std::string file_path_p,
                            std::vector<int32_t> equality_ids_p)
    : file_path(std::move(file_path_p)),
      equality_ids(std::move(equality_ids_p)) {}
  IcebergEqualityDeleteFile(const IcebergEqualityDeleteFile&) = delete;
  IcebergEqualityDeleteFile& operator=(const IcebergEqualityDeleteFile&) =
    delete;

 public:
  //! Path of the Parquet equality-delete file, retained for diagnostics.
  std::string file_path;
  //! Columns in equality_values follow this field-id order.
  std::vector<int32_t> equality_ids;
  DataChunk equality_values;
};

}  // namespace duckdb
