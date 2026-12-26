////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/main/builtins.hpp"
#include "iresearch/spatial/modules/boost/boost_module.hpp"
#include "iresearch/spatial/modules/geodesic/geodesic_module.hpp"
#include "iresearch/spatial/modules/main/spatial_functions.hpp"
#include "iresearch/spatial/modules/mvt/mvt_module.hpp"
#include "iresearch/spatial/modules/osm/osm_module.hpp"
#include "iresearch/spatial/modules/shapefile/shapefile_module.hpp"
#include "iresearch/spatial/modules/wkb/wkb_module.hpp"
#include "iresearch/spatial/spatial_types.hpp"

namespace duckdb {

void RegisterSpatial(BuiltinFunctions& loader) {
  // Register the types
  GeoTypes::Register(loader);

  RegisterSpatialCastFunctions(loader);
  RegisterSpatialScalarFunctions(loader);
  RegisterSpatialAggregateFunctions(loader);
  RegisterSpatialTableFunctions(loader);

#ifndef __FTLC__
  RegisterBoostModule(loader);
#endif
  RegisterGeodesicModule(loader);
  RegisterOSMModule(loader);
  RegisterShapefileModule(loader);
  RegisterMapboxVectorTileModule(loader);
  RegisterWKBModule(loader);
}

}  // namespace duckdb
