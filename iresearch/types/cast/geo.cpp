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
#include "iresearch/types/geometry.hpp"
#include "iresearch/types/geometry_crs.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/shape_input.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/geometry_rows.hpp"
#include "iresearch/utils/geo/sphere.hpp"
#include "iresearch/vector/executor/unary.hpp"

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

using ReadShape = std::optional<string_t> (ShapeInput::*)(const string_t&,
                                                          StringHeap&);

template<ReadShape Read, BrokenShapes Broken = BrokenShapes::REJECT>
bool ToShapes(Vector& source, Vector& result, idx_t count,
              CastParameters& parameters) {
  ShapeInput input{result.GetType(), Broken};
  auto& heap = StringVector::GetStringHeap(result);
  bool all_read = true;
  UnaryExecutor::Execute<string_t, string_t>(
    source, result, count, [&](const string_t& value) {
      const auto shape = (input.*Read)(value, heap);
      if (!shape) {
        if (input.HasErrorPlace() && !parameters.error_message) {
          input.ThrowError(parameters.source_location);
        }
        HandleCastError::AssignError(input.GetError(), parameters,
                                     input.GetErrorCode());
        all_read = false;
      }
      return shape;
    });
  StringVector::AddHeapReference(result, source);
  return all_read;
}

bool AllFit(const ShapeLimits& limits, const irs::geo::GeometryRows& rows,
            idx_t count) {
  if (const auto shape = rows.ShapeOfAll()) {
    return limits.FlawOf(*shape).empty();
  }
  for (idx_t row = 0; row != count; ++row) {
    if (rows.IsValid(row) && !limits.FlawOf(rows.ShapeAt(row)).empty()) {
      return false;
    }
  }
  return true;
}

bool IntoColumn(Vector& source, Vector& result, idx_t count,
                CastParameters& parameters) {
  const ShapeLimits limits{result.GetType()};
  if (AllFit(limits, irs::geo::GeometryRows{source}, count)) {
    result.Reinterpret(source);
    return true;
  }
  UnaryExecutor::Execute<string_t, string_t>(
    source, result, count,
    [&](const string_t& shape) -> std::optional<string_t> {
      if (const auto flaw = limits.FlawOf(irs::geo::ShapeOf(shape));
          !flaw.empty()) {
        HandleCastError::AssignError(flaw, parameters,
                                     ERRCODE_INVALID_PARAMETER_VALUE);
        return std::nullopt;
      }
      return shape;
    });
  StringVector::AddHeapReference(result, source);
  return false;
}

bool IntoGeographyColumn(Vector& source, Vector& result, idx_t count,
                         CastParameters& parameters) {
  Vector shapes{LogicalType::GEOGRAPHY(), count};
  const bool on_globe =
    GeometryToGeographyCast(source, shapes, count, parameters);
  return IntoColumn(shapes, result, count, parameters) && on_globe;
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
                      ERR_MSG(ShapeLimits{target}.FlawOf(from->GetSrid())));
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

BoundCastInfo DefaultCasts::StringToGeoCast() {
  return ToShapes<&ShapeInput::FromText>;
}

BoundCastInfo DefaultCasts::BlobToGeoCast() {
  return ToShapes<&ShapeInput::FromBinary>;
}

BoundCastInfo DefaultCasts::StoredBlobToGeoCast() {
  return ToShapes<&ShapeInput::FromBinary, BrokenShapes::KEEP>;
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
        return checks ? IntoGeographyColumn : GeometryToGeographyCast;
      }
      return checks ? IntoColumn : DefaultCasts::ReinterpretCast;
    }
    default:
      return TryVectorNullCast;
  }
}

}  // namespace duckdb
