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

#include "server/remote/iceberg/planning/metadata_io/bound_manifest_entry.hpp"

namespace duckdb {

int64_t BoundIcebergManifestEntry::GetFirstRowId() const {
  D_ASSERT(HasFirstRowId());
  return *first_row_id;
}

}  // namespace duckdb
