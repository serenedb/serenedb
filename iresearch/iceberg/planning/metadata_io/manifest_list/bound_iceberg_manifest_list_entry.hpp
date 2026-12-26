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

#include "iresearch/iceberg/core/metadata/manifest/iceberg_manifest_list.hpp"

namespace duckdb {

struct BoundIcebergManifestEntry;

struct BoundIcebergManifestListEntry {
 public:
  BoundIcebergManifestListEntry(idx_t index,
                                const IcebergManifestListEntry& entry);

 public:
  BoundIcebergManifestEntry BindEntry(const IcebergManifestEntry& entry) const;

 public:
  const IcebergManifestListEntry& entry;

 private:
  const idx_t index;
  mutable std::optional<idx_t> next_row_id;
};

}  // namespace duckdb
