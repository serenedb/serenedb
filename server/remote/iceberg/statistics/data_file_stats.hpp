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

//===----------------------------------------------------------------------===//
//! Shared helpers for populating Iceberg data-file column metrics from the
//! statistics of a written file. Used by INSERT and iceberg_rewrite_data_files.
//===----------------------------------------------------------------------===//

#include <span>
#include <string_view>

#include "iresearch/runtime/client_context.hpp"
#include "server/formats/copy/written_file.hpp"
#include "server/remote/iceberg/metadata/manifest.hpp"
#include "server/remote/iceberg/metadata/table_metadata.hpp"

namespace duckdb {

struct IcebergDataFileStats {
  //! Populate lower/upper bounds, value/null counts, and column sizes on
  //! `data_file` from the statistics of its columns.
  //! Respects write.metadata.metrics.* and enforces NOT NULL constraints.
  static void Populate(
    ClientContext& context, IcebergDataFile& data_file,
    std::span<const CopyFunctionColumnStatistics> column_statistics,
    const IcebergTableMetadata& table_metadata, std::string_view table_name);
};

}  // namespace duckdb
