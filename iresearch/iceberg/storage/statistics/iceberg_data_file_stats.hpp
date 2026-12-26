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

//===----------------------------------------------------------------------===//
//! Shared helpers for populating Iceberg data-file column metrics from COPY
//! RETURN_STATS. Used by INSERT and iceberg_rewrite_data_files.
//===----------------------------------------------------------------------===//


#include "iresearch/common/types/value.hpp"
#include "iresearch/main/client_context.hpp"

#include "iresearch/iceberg/core/metadata/manifest/iceberg_manifest.hpp"
#include "iresearch/iceberg/core/metadata/iceberg_table_metadata.hpp"

namespace duckdb {

struct IcebergDataFileStats {
	//! Populate lower/upper bounds, value/null counts, and column sizes on
	//! `data_file` from one COPY RETURN_STATS `column_statistics` map value.
	//! Respects write.metadata.metrics.* and enforces NOT NULL constraints.
	static void PopulateFromReturnStats(ClientContext &context, IcebergDataFile &data_file, const Value &column_stats,
	                                    const IcebergTableMetadata &table_metadata, std::string_view table_name);
};

} // namespace duckdb
