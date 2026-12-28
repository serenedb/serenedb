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

#include <absl/strings/str_cat.h>

#include <magic_enum/magic_enum.hpp>

#include "iresearch/common/exception/binder_exception.hpp"
#include "iresearch/common/operator/cast_operators.hpp"
#include "iresearch/common/types/geometry.hpp"
#include "iresearch/common/types/geometry_crs.hpp"
#include "iresearch/function/cast/default_casts.hpp"
#include "iresearch/function/cast/vector_cast_helpers.hpp"
#include "iresearch/geo/sphere.hpp"

namespace duckdb {
namespace {

bool GeometryToVarcharCast(Vector& source, Vector& result, idx_t count,
                           CastParameters& parameters) {
  auto& heap = StringVector::GetStringHeap(result);
  UnaryExecutor::Execute<string_t, string_t>(
    source, result, count, [&](const string_t& input) -> string_t {
      return Geometry::ToString(heap, input);
    });
  return true;
}

bool GeometryToBlobCast(Vector& source, Vector& result, idx_t count,
                        CastParameters& parameters) {
  Geometry::ToBinary(source, result);
  return true;
}

bool GeometryToGeographyCast(Vector& source, Vector& result, idx_t count,
                             CastParameters& parameters) {
  irs::geo::OntoGlobe(source, count, result);
  return true;
}

template<BrokenShapes Broken>
struct TryCastBlobToGeometry {
  template<typename SRC, typename DST>
  static bool Operation(SRC input, DST& result, Vector& result_vector,
                        CastParameters& parameters) {
    std::string error;
    if (Geometry::TryFromBinary(input, result,
                                StringVector::GetStringHeap(result_vector),
                                Broken, error)) {
      return true;
    }
    HandleCastError::AssignError(
      absl::StrCat("Could not convert BLOB to ",
                   magic_enum::enum_name(result_vector.GetType().id()), ": ",
                   error),
      parameters);
    return false;
  }
};

template<typename ToGeometry>
struct OntoGlobe {
  template<typename SRC, typename DST>
  static bool Operation(SRC input, DST& result, Vector& result_vector,
                        CastParameters& parameters) {
    if (irs::geo::HasProjectedSrid(input.AsView())) {
      HandleCastError::AssignError(std::string{irs::geo::kOnlyLonLat},
                                   parameters);
      return false;
    }
    if (!ToGeometry::template Operation<SRC, DST>(input, result, result_vector,
                                                  parameters)) {
      return false;
    }
    result =
      irs::geo::OntoGlobe(result, StringVector::GetStringHeap(result_vector));
    return true;
  }
};

template<typename ToGeometry>
BoundCastInfo ToGeoCast(const LogicalType& target) {
  if (target.id() == LogicalTypeId::GEOGRAPHY) {
    return BoundCastInfo(
      &VectorCastHelpers::TryCastStringLoop<string_t, string_t,
                                            OntoGlobe<ToGeometry>>);
  }
  return BoundCastInfo(
    &VectorCastHelpers::TryCastStringLoop<string_t, string_t, ToGeometry>);
}

void CheckCRS(const LogicalType& source, const LogicalType& target) {
  const auto* from = GeoType::GetCRS(source);
  const auto* to = GeoType::GetCRS(target);
  // TODO: Use client context (and allow extensions) to determine if the
  // cast is okay (crs's are equivalent)
  if (from && to && !from->SharesCoordinates(*to)) {
    throw BinderException(absl::StrCat(
      "Cannot cast ", magic_enum::enum_name(source.id()), " with CRS '",
      from->GetIdentifier(), "' to ", magic_enum::enum_name(target.id()),
      " with different CRS '", to->GetIdentifier(), "'"));
  }
}

}  // namespace

BoundCastInfo DefaultCasts::StringToGeoCast(const LogicalType& target) {
  return ToGeoCast<TryCastToGeometry>(target);
}

BoundCastInfo DefaultCasts::BlobToGeoCast(BindCastInput& input,
                                          const LogicalType& source,
                                          const LogicalType& target) {
  return ToGeoCast<TryCastBlobToGeometry<BrokenShapes::REJECT>>(target);
}

BoundCastInfo DefaultCasts::StoredBlobToGeoCast(const LogicalType& target) {
  return ToGeoCast<TryCastBlobToGeometry<BrokenShapes::KEEP>>(target);
}

BoundCastInfo DefaultCasts::GeoCastSwitch(BindCastInput& input,
                                          const LogicalType& source,
                                          const LogicalType& target) {
  switch (target.id()) {
    case LogicalTypeId::VARCHAR:
      return GeometryToVarcharCast;
    case LogicalTypeId::BLOB:
      return GeometryToBlobCast;
    case LogicalTypeId::GEOMETRY:
    case LogicalTypeId::GEOGRAPHY:
      CheckCRS(source, target);
      if (source.id() == LogicalTypeId::GEOMETRY &&
          target.id() == LogicalTypeId::GEOGRAPHY) {
        return GeometryToGeographyCast;
      }
      return DefaultCasts::ReinterpretCast;
    default:
      return TryVectorNullCast;
  }
}

}  // namespace duckdb
