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
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/text/number.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/vector/executor/generic.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/spatial/geometry/columnar_geometry.hpp"
#include "server/function/spatial/geometry/local_state.hpp"
#include "server/function/spatial/register.hpp"
#include "server/function/spatial/types.hpp"

namespace duckdb {
namespace {

// ######################################################################################################################
//  Cast Functions
// ######################################################################################################################

//======================================================================================================================
// GEOMETRY Casts
//======================================================================================================================

struct GeometryCasts {
  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    const auto geom_type = LogicalType::GEOMETRY();

    // Geometry -> BLOB is explicitly castable
    loader.AddCastFunction(geom_type, LogicalType::BLOB,
                           DefaultCasts::ReinterpretCast);
  }
};

//======================================================================================================================
// POINT_{2D,3D,4D} / LINESTRING_{2D,3D} / POLYGON_{2D,3D} Casts
//======================================================================================================================

struct ColumnsCasts {
  template<typename COLUMNS>
  static bool ToVarcharCast(Vector& source, Vector& result, idx_t count,
                            CastParameters& parameters) {
    ColumnsToText<COLUMNS>(source, result, count,
                           GeometryLocalState::ResetAndGet(parameters));
    return true;
  }

  template<typename COLUMNS>
  static bool ToGeometryCast(Vector& source, Vector& result, idx_t count,
                             CastParameters& parameters) {
    auto& lstate = GeometryLocalState::ResetAndGet(parameters);
    GenericExecutor::ExecuteUnary<COLUMNS, PrimitiveType<string_t>>(
      source, result, count, [&](const COLUMNS& columns) {
        sgl::geometry geom(COLUMNS::TYPE, COLUMNS::AXES > 2, COLUMNS::AXES > 3);
        columns.to_rows(lstate.GetAllocator(), geom);
        return GeometryLocalState::Serialize(result, geom);
      });
    return true;
  }

  template<typename COLUMNS>
  static bool FromGeometryCast(Vector& source, Vector& result, idx_t count,
                               CastParameters& parameters) {
    auto& lstate = GeometryLocalState::ResetAndGet(parameters);
    bool all_converted = true;
    GenericExecutor::ExecuteUnary<PrimitiveType<string_t>, COLUMNS>(
      source, result, count,
      [&](const PrimitiveType<string_t>& blob)
        -> std::optional<typename COLUMNS::ROWS> {
        sgl::geometry geom;
        lstate.Deserialize(blob.val, geom);

        const auto is_other_type = geom.get_type() != COLUMNS::TYPE;
        if (is_other_type || (COLUMNS::TYPE == sgl::geometry_type::POINT &&
                              geom.is_empty())) [[unlikely]] {
          HandleCastError::AssignError(
            absl::StrCat("Cannot cast ", is_other_type ? "non-" : "empty ",
                         COLUMNS::NAME, " GEOMETRY to ",
                         result.GetType().ToString()),
            parameters, ERRCODE_INVALID_PARAMETER_VALUE);
          all_converted = false;
          return std::nullopt;
        }
        return typename COLUMNS::ROWS(geom);
      });
    return all_converted;
  }

  template<typename COLUMNS>
  static void Register(BuiltinFunctions& loader, const LogicalType& type) {
    loader.AddCastFunction(type, LogicalType::VARCHAR,
                           BoundCastInfo(ToVarcharCast<COLUMNS>, nullptr,
                                         GeometryLocalState::InitCast),
                           1);
    loader.AddCastFunction(type, LogicalType::GEOMETRY(),
                           BoundCastInfo(ToGeometryCast<COLUMNS>, nullptr,
                                         GeometryLocalState::InitCast),
                           1);
    loader.AddCastFunction(LogicalType::GEOMETRY(), type,
                           BoundCastInfo(FromGeometryCast<COLUMNS>, nullptr,
                                         GeometryLocalState::InitCast),
                           1);
  }

  static void Register(BuiltinFunctions& loader) {
    Register<PointColumnsType<2>>(loader, GeoTypes::POINT_2D());
    Register<PointColumnsType<3>>(loader, GeoTypes::POINT_3D());
    Register<PointColumnsType<4>>(loader, GeoTypes::POINT_4D());
    Register<LineStringType<2>>(loader, GeoTypes::LINESTRING_2D());
    Register<LineStringType<3>>(loader, GeoTypes::LINESTRING_3D());
    Register<PolygonType<2>>(loader, GeoTypes::POLYGON_2D());
    Register<PolygonType<3>>(loader, GeoTypes::POLYGON_3D());

    loader.AddCastFunction(GeoTypes::POINT_3D(), GeoTypes::POINT_2D(),
                           DefaultCasts::GetDefaultCastFunction, 1);
    loader.AddCastFunction(GeoTypes::POINT_4D(), GeoTypes::POINT_2D(),
                           DefaultCasts::GetDefaultCastFunction, 1);
    loader.AddCastFunction(GeoTypes::LINESTRING_3D(), GeoTypes::LINESTRING_2D(),
                           DefaultCasts::GetDefaultCastFunction, 1);
    loader.AddCastFunction(GeoTypes::POLYGON_3D(), GeoTypes::POLYGON_2D(),
                           DefaultCasts::GetDefaultCastFunction, 1);
  }
};

//======================================================================================================================
// BOX_{2D,2DF} Casts
//======================================================================================================================

struct BoxCasts {
  static bool ToVarcharCast(Vector& source, Vector& result, idx_t count,
                            CastParameters&) {
    BoxToText(source, result, count);
    return true;
  }

  template<typename T>
  static bool ToGeometryCast(Vector& source, Vector& result, idx_t count,
                             CastParameters&) {
    using BOX_TYPE = StructTypeQuaternary<T, T, T, T>;
    GenericExecutor::ExecuteUnary<BOX_TYPE, PrimitiveType<string_t>>(
      source, result, count, [&](const BOX_TYPE& box) {
        return GeometryLocalState::Serialize(
          result, sgl::box_polygon(box.a_val, box.b_val, box.c_val, box.d_val));
      });
    return true;
  }

  static void Register(BuiltinFunctions& loader) {
    loader.AddCastFunction(GeoTypes::BOX_2D(), LogicalType::VARCHAR,
                           BoundCastInfo(ToVarcharCast), 1);
    loader.AddCastFunction(GeoTypes::BOX_2D(), LogicalType::GEOMETRY(),
                           BoundCastInfo(ToGeometryCast<double>), 1);
    loader.AddCastFunction(GeoTypes::BOX_2DF(), LogicalType::GEOMETRY(),
                           BoundCastInfo(ToGeometryCast<float>), 1);
  }
};

}  // namespace

void BoxToText(const Vector& source, Vector& result, idx_t count) {
  using BOX_TYPE = StructTypeQuaternary<double, double, double, double>;
  constexpr idx_t MAX_SIZE =
    std::string_view("BOX( ,  )").size() + 4 * NumberText::SLACK;
  auto& allocator = StringVector::GetStringHeap(result).GetAllocator();
  GenericExecutor::ExecuteUnary<BOX_TYPE, PrimitiveType<string_t>>(
    source, result, count, [&](const BOX_TYPE& box) {
      return StringVector::WriteToHeap(allocator, MAX_SIZE, [&](char* buffer) {
        auto* out = buffer;
        const auto write = [&](std::string_view before, double value) {
          memcpy(out, before.data(), before.size());
          out = NumberText::WriteFloat<NumberText::DuckDB>(value,
                                                           out + before.size());
        };
        write("BOX(", box.a_val);
        write(" ", box.b_val);
        write(", ", box.c_val);
        write(" ", box.d_val);
        *out++ = ')';
        return out - buffer;
      });
    });
}

// ######################################################################################################################
//  Register
// ######################################################################################################################

void RegisterSpatialCastFunctions(BuiltinFunctions& loader) {
  GeometryCasts::Register(loader);
  ColumnsCasts::Register(loader);
  BoxCasts::Register(loader);
}

}  // namespace duckdb
