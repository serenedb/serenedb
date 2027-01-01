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

#include <cstdint>
#include <vector>

#include "iresearch/vector/data_chunk.hpp"
#include "server/remote/iceberg/metadata/manifest_list.hpp"

namespace duckdb::manifest_list {

//! Produces IcebergManifests read, from the 'manifest_list'
void ReadChunk(DataChunk& chunk, int32_t table_format_version,
               irs::TrackedVector<IcebergManifestListEntry>& result);

}  // namespace duckdb::manifest_list
