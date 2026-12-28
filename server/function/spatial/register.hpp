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

#include "iresearch/utils/typedefs.hpp"

namespace duckdb {

class BuiltinFunctions;
class Vector;

void RegisterSpatialScalarFunctions(BuiltinFunctions& loader);
void RegisterSpatialAggregateFunctions(BuiltinFunctions& loader);
void RegisterSpatialCastFunctions(BuiltinFunctions& loader);
void RegisterSpatialTableFunctions(BuiltinFunctions& loader);

void BoxToText(const Vector& source, Vector& result, idx_t count);

}  // namespace duckdb
