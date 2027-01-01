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

#include "server/formats/parquet/reader.hpp"
#include "server/function/set.hpp"

namespace duckdb {

std::vector<TableFunction> ParquetMetadataFunctions();

}  // namespace duckdb
