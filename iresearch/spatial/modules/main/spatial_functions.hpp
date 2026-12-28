#pragma once

#include "iresearch/common/typedefs.hpp"

namespace duckdb {

class BuiltinFunctions;
class Vector;

void RegisterSpatialScalarFunctions(BuiltinFunctions &loader);
void RegisterSpatialAggregateFunctions(BuiltinFunctions &loader);
void RegisterSpatialCastFunctions(BuiltinFunctions &loader);
void RegisterSpatialTableFunctions(BuiltinFunctions &loader);

void BoxToText(const Vector &source, Vector &result, idx_t count);

} // namespace duckdb
