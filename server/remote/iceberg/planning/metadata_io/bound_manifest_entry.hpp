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

#include "server/remote/iceberg/metadata/manifest.hpp"

namespace duckdb {

struct BoundIcebergManifestListEntry;

struct BoundIcebergManifestEntry {
  friend struct BoundIcebergManifestListEntry;

 private:
  //! Can only be constructed by BoundIcebergManifestListEntry
  BoundIcebergManifestEntry(idx_t file_idx, const IcebergManifestEntry& entry)
    : manifest_file_idx(file_idx), entry(entry) {}
  BoundIcebergManifestEntry(idx_t file_idx, const IcebergManifestEntry& entry,
                            int64_t first_row_id)
    : manifest_file_idx(file_idx), entry(entry), first_row_id(first_row_id) {}

 public:
  int64_t GetFirstRowId() const;
  bool HasFirstRowId() const { return !!first_row_id; }

 public:
  //! Reference to the IcebergManifestListEntry this entry originates from
  idx_t manifest_file_idx;
  const IcebergManifestEntry& entry;

 private:
  //! The materialized first row id of the data file
  std::optional<int64_t> first_row_id;
};

}  // namespace duckdb
