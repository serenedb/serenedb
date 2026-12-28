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

#include "server/function/builtin/modules.hpp"
#include "server/function/spatial/boost/module.hpp"
#include "server/function/spatial/mvt.hpp"
#include "server/function/spatial/osm.hpp"
#include "server/function/spatial/shapefile.hpp"

namespace duckdb {

void RegisterSpatial(BuiltinFunctions& loader) {
  RegisterBoostModule(loader);
  RegisterOSMModule(loader);
  RegisterShapefileModule(loader);
  RegisterMapboxVectorTileModule(loader);
}

}  // namespace duckdb
