
#include "server/database/engine.hpp"

#include "server/function/spatial/boost/module.hpp"
#include "server/function/spatial/geodesic.hpp"
#include "server/function/spatial/mvt.hpp"
#include "server/function/spatial/functions.hpp"
#include "server/function/spatial/osm.hpp"
#include "server/function/spatial/shapefile.hpp"
#include "server/function/spatial/wkb.hpp"
#include "server/planner/operator/spatial_operator.hpp"
#include "server/optimizer/spatial_join.hpp"
#include "server/function/spatial/types.hpp"
#include "server/function/spatial/settings.hpp"
#include "server/database/builtins.hpp"

namespace duckdb {

void RegisterSpatial(BuiltinFunctions &loader) {

	// Register the types
	GeoTypes::Register(loader);

	RegisterSpatialCastFunctions(loader);
	RegisterSpatialScalarFunctions(loader);
	RegisterSpatialAggregateFunctions(loader);
	RegisterSpatialTableFunctions(loader);

	RegisterBoostModule(loader);
	RegisterGeodesicModule(loader);
	RegisterOSMModule(loader);
	RegisterShapefileModule(loader);
	RegisterMapboxVectorTileModule(loader);
	RegisterWKBModule(loader);
}

} // namespace duckdb
