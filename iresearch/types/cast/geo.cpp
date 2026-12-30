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

#include "iresearch/types/cast/geo.hpp"

#include <absl/strings/str_cat.h>

#include <magic_enum/magic_enum.hpp>

#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/cast/vector_helpers.hpp"
#include "iresearch/types/geometry.hpp"
#include "iresearch/types/geometry_crs.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/sphere.hpp"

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

bool AreExtended(Vector& shapes, idx_t count, uint32_t srid) {
  if (srid != 0) {
    return false;
  }
  if (shapes.GetVectorType() == VectorType::SHREDDED_VECTOR) {
    shapes.Flatten();
  }
  const auto values = shapes.Values<string_t>();
  bool are_extended = true;
  for (idx_t row = 0; row != count; ++row) {
    const auto shape = values[row];
    are_extended &=
      !shape.IsValid() || Geometry::IsExtended(shape.GetValueUnsafe(), srid);
  }
  return are_extended;
}

bool GeometryToBlobCast(Vector& source, Vector& result, idx_t count,
                        CastParameters& parameters) {
  const auto srid = GeoType::GetSrid(source.GetType());
  if (AreExtended(source, count, srid)) {
    result.Reinterpret(source);
    return true;
  }
  auto& heap = StringVector::GetStringHeap(result);
  bool shares_input = false;
  UnaryExecutor::Execute<string_t, string_t>(
    source, result, count, [&](const string_t& shape) {
      if (Geometry::IsExtended(shape, srid)) {
        shares_input = true;
        return shape;
      }
      auto extended = heap.EmptyString(Geometry::ExtendedSize(shape, srid));
      Geometry::WriteExtended(shape, srid, extended.GetDataWriteable());
      extended.Finalize();
      return extended;
    });
  if (shares_input) {
    StringVector::AddHeapReference(result, source);
  }
  return true;
}

bool GeometryToGeographyCast(Vector& source, Vector& result, idx_t count,
                             CastParameters& parameters) {
  return irs::geo::OntoGlobe(
    source, count, result, [&](std::string_view error) {
      HandleCastError::AssignError(error, parameters,
                                   ERRCODE_INVALID_PARAMETER_VALUE);
    });
}

struct TextToGeometry {
  template<typename SRC, typename DST>
  static bool Operation(SRC input, DST& result, Vector& result_vector,
                        CastParameters& parameters) {
    auto& heap = StringVector::GetStringHeap(result_vector);
    if (!parameters.error_message) {
      return Geometry::FromString(input, result, heap, parameters.strict,
                                  parameters.source_location);
    }
    std::string error_message;
    if (Geometry::TryFromString(input, result, heap, error_message)) {
      return true;
    }
    HandleCastError::AssignError(error_message, parameters,
                                 ERRCODE_INVALID_TEXT_REPRESENTATION);
    return false;
  }
};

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
      parameters, ERRCODE_INVALID_BINARY_REPRESENTATION);
    return false;
  }
};

template<typename ToGeometry>
struct OntoGlobe {
  template<typename SRC, typename DST>
  static bool Operation(SRC input, DST& result, Vector& result_vector,
                        CastParameters& parameters) {
    if (irs::geo::HasProjectedSrid(input.AsView())) {
      HandleCastError::AssignError(irs::geo::kOnlyLonLat, parameters,
                                   ERRCODE_INVALID_PARAMETER_VALUE);
      return false;
    }
    if (!ToGeometry::template Operation<SRC, DST>(input, result, result_vector,
                                                  parameters)) {
      return false;
    }
    std::string error;
    if (!irs::geo::TryOntoGlobe(
          result, StringVector::GetStringHeap(result_vector), error)) {
      HandleCastError::AssignError(error, parameters,
                                   ERRCODE_INVALID_PARAMETER_VALUE);
      return false;
    }
    return true;
  }
};

std::string SridMismatch(uint32_t own, uint32_t wanted) {
  return absl::StrCat("Geometry SRID (", own, ") does not match column SRID (",
                      wanted, ")");
}

std::optional<std::string> ShapeMismatch(const GeometryShape& own,
                                         const GeometryShape& wanted) {
  if (wanted.type != GeometryType::INVALID && own.type != wanted.type) {
    return absl::StrCat("Geometry type (", GeoType::ShapeName({own.type}),
                        ") does not match column type (",
                        GeoType::ShapeName({wanted.type}), ")");
  }
  for (const auto& [axis, own_has, wanted_has] :
       {std::tuple{"Z", HasZ(own.vertex), HasZ(wanted.vertex)},
        std::tuple{"M", HasM(own.vertex), HasM(wanted.vertex)}}) {
    if (own_has != wanted_has) {
      return own_has ? absl::StrCat("Geometry has ", axis,
                                    " dimension but column does not")
                     : absl::StrCat("Column has ", axis,
                                    " dimension but geometry does not");
    }
  }
  return std::nullopt;
}

GeometryShape ShapeOf(const string_t& geometry) {
  const auto [type, vertex] = Geometry::GetType(geometry);
  return {type, vertex};
}

template<typename ToGeometry>
struct IntoColumn {
  template<typename SRC, typename DST>
  static bool Operation(SRC input, DST& result, Vector& result_vector,
                        CastParameters& parameters) {
    if (!ToGeometry::template Operation<SRC, DST>(input, result, result_vector,
                                                  parameters)) {
      return false;
    }
    if (const auto mismatch =
          MismatchOf(result_vector.GetType(),
                     irs::geo::SridOf(input.AsView()).value_or(0), result)) {
      HandleCastError::AssignError(*mismatch, parameters,
                                   ERRCODE_INVALID_PARAMETER_VALUE);
      return false;
    }
    return true;
  }
};

template<typename ToGeometry>
BoundCastInfo ToGeoCast(const LogicalType& target) {
  const auto cast = [&]<typename Target> {
    return LimitsShapes(target)
             ? BoundCastInfo(
                 &VectorCastHelpers::TryCastStringLoop<string_t, string_t,
                                                       IntoColumn<Target>>)
             : BoundCastInfo(
                 &VectorCastHelpers::TryCastStringLoop<string_t, string_t,
                                                       Target>);
  };
  return target.id() == LogicalTypeId::GEOGRAPHY
           ? cast.template operator()<OntoGlobe<ToGeometry>>()
           : cast.template operator()<ToGeometry>();
}

bool CheckShapes(const Vector& shapes, Vector& result, idx_t count,
                 CastParameters& parameters) {
  bool all_match = true;
  Vector checked{result.GetType(), count};
  UnaryExecutor::Execute<string_t, string_t>(
    shapes, checked, count,
    [&](const string_t& shape) -> std::optional<string_t> {
      if (const auto mismatch = MismatchOf(result.GetType(), 0, shape)) {
        HandleCastError::AssignError(*mismatch, parameters,
                                     ERRCODE_INVALID_PARAMETER_VALUE);
        all_match = false;
        return std::nullopt;
      }
      return shape;
    });
  StringVector::AddHeapReference(checked, shapes);
  result.Reference(checked);
  return all_match;
}

bool GeoIntoColumn(Vector& source, Vector& result, idx_t count,
                   CastParameters& parameters) {
  return CheckShapes(source, result, count, parameters);
}

bool GeometryIntoGeographyColumn(Vector& source, Vector& result, idx_t count,
                                 CastParameters& parameters) {
  Vector shapes{LogicalType::GEOGRAPHY(), count};
  return GeometryToGeographyCast(source, shapes, count, parameters) &&
         CheckShapes(shapes, result, count, parameters);
}

void CheckCRS(const LogicalType& source, const LogicalType& target) {
  const auto* from = GeoType::GetCRS(source);
  const auto* to = GeoType::GetCRS(target);
  if (from && to && !from->SharesCoordinates(*to)) {
    const bool names_srid =
      to->GetSrid() != 0 &&
      to->GetIdentifier() ==
        CoordinateReferenceSystem::NameOf(
          to->GetSrid(), CoordinateReferenceSystem::NameForm::Short);
    if (from->GetSrid() != 0 && names_srid) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG(SridMismatch(from->GetSrid(), to->GetSrid())));
    }
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_CANNOT_COERCE),
      ERR_MSG("Cannot cast ", magic_enum::enum_name(source.id()), " with CRS '",
              from->GetNameBeside(*to), "' to ",
              magic_enum::enum_name(target.id()), " with different CRS '",
              to->GetNameBeside(*from), "'"));
  }
}

}  // namespace

bool LimitsShapes(const LogicalType& type) {
  return GeoType::GetSrid(type) != 0 || GeoType::GetShape(type);
}

std::optional<std::string> MismatchOf(const LogicalType& type, uint32_t srid,
                                      const string_t& shape) {
  if (const auto wanted = GeoType::GetSrid(type);
      srid != 0 && wanted != 0 && srid != wanted) {
    return SridMismatch(srid, wanted);
  }
  const auto wanted = GeoType::GetShape(type);
  return wanted ? ShapeMismatch(ShapeOf(shape), *wanted) : std::nullopt;
}

void SridOfShapes::Add(uint32_t srid) {
  if (srid != 0 && _srid != 0 && srid != _srid) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("The shapes of an array share one coordinate system, but these "
              "have the SRIDs ",
              _srid, " and ", srid));
  }
  _srid = std::max(_srid, srid);
}

const LogicalType& InnermostType(const LogicalType& type) {
  switch (type.id()) {
    case LogicalTypeId::LIST:
      return InnermostType(ListType::GetChildType(type));
    case LogicalTypeId::ARRAY:
      return InnermostType(ArrayType::GetChildType(type));
    default:
      return type;
  }
}

LogicalType WithInnermostType(const LogicalType& type,
                              const LogicalType& element) {
  switch (type.id()) {
    case LogicalTypeId::LIST:
      return LogicalType::LIST(
        WithInnermostType(ListType::GetChildType(type), element));
    case LogicalTypeId::ARRAY:
      return LogicalType::ARRAY(
        WithInnermostType(ArrayType::GetChildType(type), element),
        ArrayType::GetSize(type));
    default:
      return element;
  }
}

BoundCastInfo DefaultCasts::StringToGeoCast(const LogicalType& target) {
  return ToGeoCast<TextToGeometry>(target);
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
    case LogicalTypeId::GEOGRAPHY: {
      CheckCRS(source, target);
      const auto shape = GeoType::GetShape(target);
      const bool checks = shape && GeoType::GetShape(source) != shape;
      if (source.id() == LogicalTypeId::GEOMETRY &&
          target.id() == LogicalTypeId::GEOGRAPHY) {
        return checks ? GeometryIntoGeographyColumn : GeometryToGeographyCast;
      }
      return checks ? GeoIntoColumn : DefaultCasts::ReinterpretCast;
    }
    default:
      return TryVectorNullCast;
  }
}

}  // namespace duckdb
