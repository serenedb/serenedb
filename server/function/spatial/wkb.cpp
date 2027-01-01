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

#include "server/function/spatial/wkb.hpp"

#include "iresearch/types/geometry.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "server/catalog/types/builtin.hpp"
#include "server/function/builtin/loader.hpp"

namespace duckdb {
namespace {

struct WKBTypes {
  static LogicalType WKB_BLOB() {
    static const auto type =
      LogicalType::Builtin(LogicalType::BLOB, irs::pg::kSdbWkbBlob, "WKB_BLOB");
    return type;
  }

  static bool ToWKBCast(Vector& source, Vector& result, idx_t count,
                        CastParameters&) {
    Geometry::ToBinary(source, result);
    return true;
  }

  static void Register(BuiltinFunctions& loader) {
    // Register the WKB_BLOB type
    loader.AddType("wkb_blob", WKB_BLOB(), irs::pg::kSdbWkbBlob);

    // Also register casts
    // WKB_BLOB -> GEOMETRY (Implicit)
    loader.AddCastFunction(WKB_BLOB(), LogicalType::GEOMETRY(),
                           DefaultCasts::BlobToGeoCast, 1);

    // WKB_BLOB -> BLOB (Implicit)
    loader.AddCastFunction(WKB_BLOB(), LogicalType::BLOB,
                           DefaultCasts::ReinterpretCast, 1);

    // TODO: Remove support for this in the future
    // GEOMETRY -> WKB_BLOB (Explicit)
    loader.AddCastFunction(LogicalType::GEOMETRY(), WKB_BLOB(), ToWKBCast);

    // TODO: Remove support for this in the future
    // BLOB -> WKB_BLOB (Explicit)
    loader.AddCastFunction(LogicalType::BLOB, WKB_BLOB(),
                           DefaultCasts::ReinterpretCast);
  }
};

}  // namespace

void RegisterWKBModule(BuiltinFunctions& loader) { WKBTypes::Register(loader); }

}  // namespace duckdb
