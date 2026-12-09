
#include "iresearch/spatial/spatial_extension.hpp"

#include "iresearch/duckdb.hpp"
#if SPATIAL_USE_RTREE
#include "index/rtree/rtree.hpp"
#include "spatial/index/rtree/rtree_module.hpp"
#endif
#if SPATIAL_USE_GEOS
#include "iresearch/spatial/modules/geos/geos_module.hpp"
#endif
#if SPATIAL_USE_BOOST
#include "iresearch/spatial/modules/boost/boost_module.hpp"
#endif
#include "iresearch/spatial/modules/geodesic/geodesic_module.hpp"
#include "iresearch/spatial/modules/mvt/mvt_module.hpp"
#include "iresearch/spatial/operators/spatial_operator_extension.hpp"
#include "iresearch/spatial/modules/main/spatial_functions.hpp"
#include "iresearch/spatial/modules/osm/osm_module.hpp"
#include "iresearch/spatial/modules/shapefile/shapefile_module.hpp"
#include "iresearch/spatial/modules/wkb/wkb_module.hpp"
#include "iresearch/spatial/operators/spatial_operator_extension.hpp"
#include "iresearch/spatial/operators/spatial_join_optimizer.hpp"
#include "iresearch/spatial/spatial_types.hpp"
#include "iresearch/spatial/spatial_settings.hpp"

namespace duckdb {

static void LoadInternal(ExtensionLoader &loader) {

	// Register the types
	GeoTypes::Register(loader);

	// Register Settings
	SpatialSettings::Register(loader);

	RegisterSpatialCastFunctions(loader);
	RegisterSpatialScalarFunctions(loader);
	RegisterSpatialAggregateFunctions(loader);
	RegisterSpatialTableFunctions(loader);
	SpatialJoinOptimizer::Register(loader);

#if SPATIAL_USE_GEOS
	RegisterGEOSModule(loader);
#endif
#if SPATIAL_USE_BOOST
	RegisterBoostModule(loader);
#endif
	RegisterGeodesicModule(loader);
	RegisterOSMModule(loader);
	RegisterShapefileModule(loader);
	RegisterMapboxVectorTileModule(loader);
	RegisterWKBModule(loader);

#if SPATIAL_USE_RTREE
	RTreeModule::RegisterIndex(loader);
	RTreeModule::RegisterIndexPragmas(loader);
	RTreeModule::RegisterIndexScan(loader);
	RTreeModule::RegisterIndexPlanScan(loader);
#endif

	RegisterSpatialOperatorExtension(loader.GetDatabaseInstance());
}

void SpatialExtension::Load(ExtensionLoader &loader) {
	LoadInternal(loader);
}

std::string SpatialExtension::Name() {
	return "spatial";
}

} // namespace duckdb

extern "C" {

DUCKDB_CPP_EXTENSION_ENTRY(spatial, loader) {
	duckdb::LoadInternal(loader);
}
}
