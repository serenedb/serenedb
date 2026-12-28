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

#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/utils/typedefs.hpp"

namespace duckdb {

class IcebergSnapshot;

struct IcebergSnapshotScanInfo {
  //! The snapshot to scan
  optional_ptr<const IcebergSnapshot> snapshot;
  //! The schema id assigned to the scan (either from table metadata or the
  //! snapshot)
  int32_t schema_id;
};

}  // namespace duckdb
