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

#include "server/function/spatial/register.hpp"

#include "server/function/builtin/modules.hpp"
#include "server/function/spatial/boost/module.hpp"
#include "server/function/spatial/geodesic.hpp"
#include "server/function/spatial/mvt.hpp"
#include "server/function/spatial/osm.hpp"
#include "server/function/spatial/shapefile.hpp"
#include "server/function/spatial/types.hpp"
#include "server/function/spatial/wkb.hpp"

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
