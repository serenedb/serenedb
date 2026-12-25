
#include "iresearch/duckdb.hpp"

#include "iresearch/spatial/modules/boost/boost_module.hpp"
#include "iresearch/spatial/modules/geodesic/geodesic_module.hpp"
#include "iresearch/spatial/modules/mvt/mvt_module.hpp"
#include "iresearch/spatial/modules/main/spatial_functions.hpp"
#include "iresearch/spatial/modules/osm/osm_module.hpp"
#include "iresearch/spatial/modules/shapefile/shapefile_module.hpp"
#include "iresearch/spatial/modules/wkb/wkb_module.hpp"
#include "iresearch/spatial/operators/spatial_operator_extension.hpp"
#include "iresearch/spatial/operators/spatial_join_optimizer.hpp"
#include "iresearch/spatial/spatial_types.hpp"
#include "iresearch/spatial/spatial_settings.hpp"
#include "iresearch/main/builtins.hpp"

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
