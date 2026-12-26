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

#include <span>

#include "iresearch/iceberg/core/deletes/iceberg_delete_data.hpp"

namespace duckdb {

struct IcebergPuffinFile {
  std::string bytes;
  int64_t blob_offset;
  int64_t blob_size;
};

struct IcebergDeletionVector {
  static std::shared_ptr<IcebergDeleteData> FromBlob(
    const IcebergFileIdentity& file, const_data_ptr_t blob, idx_t blob_length);
  static IcebergPuffinFile ToPuffinFile(roaring::api::roaring64_bitmap_t& rows,
                                        std::string_view referenced_data_file);
};

}  // namespace duckdb
