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

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "server/remote/iceberg/deletes/file.hpp"

namespace duckdb {

//! Resolved file metadata, sufficient to enumerate and open a data file.
struct IcebergDataFileDescriptor {
  //! Path used to open the file, possibly relocated by allow_moved_paths.
  std::string file_path;
  //! Original Iceberg path used to match positional deletes.
  std::string original_file_path;
  std::string file_format;
  int64_t file_size_in_bytes = 0;
  int64_t record_count = 0;
  std::optional<int64_t> sequence_number;
  std::optional<int64_t> first_row_id;
  int32_t partition_spec_id = 0;
};

//! Complete materialized scan input, with no references to planner-owned
//! manifests.
struct IcebergFileScanTask : public IcebergDataFileDescriptor {
  IcebergFileScanTask() = default;
  explicit IcebergFileScanTask(IcebergDataFileDescriptor file)
    : IcebergDataFileDescriptor(std::move(file)) {}

  irs::containers::FlatHashMap<int32_t, Value> partition_constants;
  irs::TrackedVector<IcebergDeleteFile> delete_files;
};

}  // namespace duckdb
