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

#include <memory>

namespace duckdb {

struct FunctionData;

// Helper class to extract the constant distance from the ST_DWithin function.
struct ST_DWithinHelper {
  static bool TryGetConstDistance(
    const std::unique_ptr<FunctionData>& bind_data, double& result);
};

}  // namespace duckdb
