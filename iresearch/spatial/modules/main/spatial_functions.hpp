#pragma once

#include "iresearch/common/typedefs.hpp"

namespace duckdb {

class BuiltinFunctions;

void RegisterSpatialScalarFunctions(BuiltinFunctions &loader);
void RegisterSpatialAggregateFunctions(BuiltinFunctions &loader);
void RegisterSpatialCastFunctions(BuiltinFunctions &loader);
void RegisterSpatialTableFunctions(BuiltinFunctions &loader);

// TODO: Move these
class Vector;
struct CoreVectorOperations {
public:
	static void Point2DToVarchar(Vector &source, Vector &result, idx_t count);
	static void Point3DToVarchar(Vector &source, Vector &result, idx_t count);
	static void Point4DToVarchar(Vector &source, Vector &result, idx_t count);
	static void LineString2DToVarchar(Vector &source, Vector &result, idx_t count);
	static void LineString3DToVarchar(Vector &source, Vector &result, idx_t count);
	static void Polygon2DToVarchar(Vector &source, Vector &result, idx_t count);
	static void Polygon3DToVarchar(Vector &source, Vector &result, idx_t count);
	static void Box2DToVarchar(Vector &source, Vector &result, idx_t count);
};

} // namespace duckdb
