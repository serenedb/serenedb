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
#include "iresearch/spatial/modules/mvt/mvt_module.hpp"
#include "iresearch/spatial/modules/osm/osm_module.hpp"
#include "iresearch/spatial/modules/shapefile/shapefile_module.hpp"

namespace duckdb {

void RegisterSpatial(BuiltinFunctions& loader) {
  RegisterBoostModule(loader);
  RegisterOSMModule(loader);
  RegisterShapefileModule(loader);
  RegisterMapboxVectorTileModule(loader);
}

}  // namespace duckdb
