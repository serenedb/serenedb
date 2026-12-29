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

#include <vector>

#include "iresearch/vector/data_chunk.hpp"
#include "server/remote/iceberg/metadata/manifest_list.hpp"

namespace duckdb {

void ReadManifestListChunk(DataChunk& chunk, int32_t table_format_version,
                           std::vector<IcebergManifestListEntry>& result);

}  // namespace duckdb
