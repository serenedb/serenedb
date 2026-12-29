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

#include <absl/strings/str_cat.h>

#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/cast/vector_helpers.hpp"
#include "iresearch/types/geometry.hpp"
#include "iresearch/types/geometry_crs.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace duckdb {

static bool GeometryToVarcharCast(Vector& source, Vector& result, idx_t count,
                                  CastParameters& parameters) {
  auto& heap = StringVector::GetStringHeap(result);
  UnaryExecutor::Execute<string_t, string_t>(
    source, result, count, [&](const string_t& input) -> string_t {
      return Geometry::ToString(heap, input);
    });
  return true;
}

static bool GeometryToBlobCast(Vector& source, Vector& result, idx_t count,
                               CastParameters& parameters) {
  Geometry::ToBinary(source, result);
  return true;
}

struct TryCastBlobToGeometry {
  template<typename SRC, typename DST>
  static bool Operation(SRC input, DST& result, Vector& result_vector,
                        CastParameters& parameters) {
    std::string error;
    if (Geometry::TryFromBinary(
          input, result, StringVector::GetStringHeap(result_vector), error)) {
      return true;
    }
    HandleCastError::AssignError(
      absl::StrCat("Could not convert BLOB to GEOMETRY: ", error), parameters,
      ERRCODE_INVALID_BINARY_REPRESENTATION);
    return false;
  }
};

BoundCastInfo DefaultCasts::BlobToGeoCast(BindCastInput& input,
                                          const LogicalType& source,
                                          const LogicalType& target) {
  return BoundCastInfo(
    &VectorCastHelpers::TryCastStringLoop<string_t, string_t,
                                          TryCastBlobToGeometry>);
}

BoundCastInfo DefaultCasts::GeoCastSwitch(BindCastInput& input,
                                          const LogicalType& source,
                                          const LogicalType& target) {
  // now switch on the result type
  switch (target.id()) {
    case LogicalTypeId::VARCHAR:
      return GeometryToVarcharCast;
    case LogicalTypeId::BLOB:
      return GeometryToBlobCast;
    case LogicalTypeId::GEOMETRY: {
      // If the coordinate reference systems differ, we may not be able to cast
      if (GeoType::HasCRS(source) && GeoType::HasCRS(target)) {
        auto& target_crs = GeoType::GetCRS(target);
        auto& source_crs = GeoType::GetCRS(source);

        // TODO: Use client context (and allow extensions) to determine if the
        // cast is okay (crs's are equivalent)

        if (!source_crs.Equals(target_crs)) {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                          ERR_MSG("Cannot cast GEOMETRY with CRS '",
                                  source_crs.GetIdentifier(),
                                  "' to GEOMETRY with different CRS '",
                                  target_crs.GetIdentifier(), "'"));
        }
      }
      // The actual data representation stays the same, so we can do a
      // reinterpret cast
      return DefaultCasts::ReinterpretCast;
    }
    default:
      return TryVectorNullCast;
  }
}

}  // namespace duckdb
