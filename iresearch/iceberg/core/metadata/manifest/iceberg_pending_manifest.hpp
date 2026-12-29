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

//! Content retained by a transaction until a commit attempt assigns a manifest
//! path and identity.
class IcebergPendingManifest {
 public:
  IcebergPendingManifest(IcebergManifestMetadata metadata,
                         irs::TrackedVector<IcebergManifestEntry> entries)
    : metadata(std::move(metadata)), entries(std::move(entries)) {}

  const IcebergManifestMetadata& GetMetadata() const { return metadata; }
  const irs::TrackedVector<IcebergManifestEntry>& GetEntries() const {
    return entries;
  }

  //! Adapt to the scanner's manifest representation without allocating a file
  //! path. Sequence numbers and row IDs belong to this scan, not to the pending
  //! content.
  IcebergManifestListEntry CreateScanEntry(
    const IcebergTableMetadata& table_metadata,
    sequence_number_t sequence_number, int64_t& next_row_id) const;

 private:
  IcebergManifestMetadata metadata;
  irs::TrackedVector<IcebergManifestEntry> entries;
};

}  // namespace duckdb
