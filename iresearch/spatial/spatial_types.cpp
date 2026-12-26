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

#include "iresearch/spatial/spatial_types.hpp"

#include "iresearch/common/type_visitor.hpp"
#include "iresearch/common/types/geometry_crs.hpp"
#include "iresearch/function/built_in_functions.hpp"
#include "iresearch/pg/catalog/builtin_types.hpp"

namespace duckdb {
namespace {

LogicalType Coordinates(const LogicalType& type,
                        std::span<const std::string_view> names) {
  child_list_t<LogicalType> children;
  children.reserve(names.size());
  for (const auto name : names) {
    children.emplace_back(name, type);
  }
  return LogicalType::STRUCT(std::move(children));
}

constexpr std::string_view POINT_NAMES[] = {"x", "y", "z", "m"};
constexpr std::string_view BOX_NAMES[] = {"min_x", "min_y", "max_x", "max_y"};

LogicalType Point(size_t dimensions) {
  return Coordinates(LogicalType::DOUBLE,
                     std::span(POINT_NAMES).first(dimensions));
}

}  // namespace

LogicalType GeoTypes::POINT_2D() {
  static const auto type =
    LogicalType::Builtin(Point(2), irs::pg::kSdbPoint2D, "POINT_2D");
  return type;
}

LogicalType GeoTypes::POINT_3D() {
  static const auto type =
    LogicalType::Builtin(Point(3), irs::pg::kSdbPoint3D, "POINT_3D");
  return type;
}

LogicalType GeoTypes::POINT_4D() {
  static const auto type =
    LogicalType::Builtin(Point(4), irs::pg::kSdbPoint4D, "POINT_4D");
  return type;
}

LogicalType GeoTypes::BOX_2D() {
  static const auto type = LogicalType::Builtin(
    Coordinates(LogicalType::DOUBLE, BOX_NAMES), irs::pg::kSdbBox2D, "BOX_2D");
  return type;
}

LogicalType GeoTypes::BOX_2DF() {
  static const auto type = LogicalType::Builtin(
    Coordinates(LogicalType::FLOAT, BOX_NAMES), irs::pg::kSdbBox2DF, "BOX_2DF");
  return type;
}

LogicalType GeoTypes::LINESTRING_2D() {
  static const auto type = LogicalType::Builtin(
    LogicalType::LIST(Point(2)), irs::pg::kSdbLinestring2D, "LINESTRING_2D");
  return type;
}

LogicalType GeoTypes::LINESTRING_3D() {
  static const auto type = LogicalType::Builtin(
    LogicalType::LIST(Point(3)), irs::pg::kSdbLinestring3D, "LINESTRING_3D");
  return type;
}

LogicalType GeoTypes::POLYGON_2D() {
  static const auto type =
    LogicalType::Builtin(LogicalType::LIST(LogicalType::LIST(Point(2))),
                         irs::pg::kSdbPolygon2D, "POLYGON_2D");
  return type;
}

LogicalType GeoTypes::POLYGON_3D() {
  static const auto type =
    LogicalType::Builtin(LogicalType::LIST(LogicalType::LIST(Point(3))),
                         irs::pg::kSdbPolygon3D, "POLYGON_3D");
  return type;
}

LogicalType GeoTypes::ENUM(sdb::catalog::Oid oid, std::string_view name,
                           std::span<const std::string_view> members) {
  Vector labels(LogicalType::VARCHAR, members.size());
  auto* data = FlatVector::GetDataMutable<string_t>(labels);
  for (idx_t i = 0; i < members.size(); i++) {
    data[i] = StringVector::AddString(labels, members[i]);
  }
  return LogicalType::Builtin(LogicalType::ENUM(labels, members.size()), oid,
                              std::string(name));
}

static std::unique_ptr<FunctionData> PropagateTypesInternal(
  ClientContext& context, BoundSimpleFunction& bound_function,
  std::span<const std::unique_ptr<Expression>> arguments) {
  CoordinateReferenceSystem crs;
  auto found_crs = false;

  for (idx_t arg_idx = 0; arg_idx < arguments.size(); arg_idx++) {
    const auto& arg = arguments[arg_idx];

    auto has_crs = false;

    TypeVisitor::Contains(arg->GetReturnType(), [&](const LogicalType& type) {
      if (type.id() == LogicalTypeId::GEOMETRY && GeoType::HasCRS(type)) {
        has_crs = true;
        if (!found_crs) {
          found_crs = true;
          crs = GeoType::GetCRS(type);
        } else {
          auto& type_crs = GeoType::GetCRS(type);
          if (!crs.Equals(type_crs)) {
            throw BinderException(arg->GetQueryLocation(),
                                  "Cannot call function %s with geometries of "
                                  "different coordinate reference systems "
                                  "(CRS).\n"
                                  "First geometry type is in '%s' which is not "
                                  "compatible with '%s'.\n"
                                  " * Use 'ST_Transform' to convert geometries "
                                  "to the same CRS before passing them to this "
                                  "function.\n"
                                  " * Use 'ST_SetCRS' to explicitly override "
                                  "the CRS of a geometry expression, without "
                                  "performing a "
                                  "transformation.\n",
                                  bound_function.GetName(), crs.GetIdentifier(),
                                  type_crs.GetIdentifier());
          }
        }
      }
      return false;
    });

    if (has_crs) {
      // Override the type so that we set the CRS
      bound_function.GetArguments()[arg_idx] = arg->GetReturnType();
    }
  }

  const auto return_has_geom = TypeVisitor::Contains(
    bound_function.GetReturnType(), LogicalTypeId::GEOMETRY);
  if (found_crs && return_has_geom) {
    // If the return type is geometry, we need to set the CRS on it as well
    bound_function.SetReturnType(TypeVisitor::VisitReplace(
      bound_function.GetReturnType(), [&](const LogicalType& type) {
        if (type.id() == LogicalTypeId::GEOMETRY) {
          return LogicalType::GEOMETRY(crs);
        }
        return type;
      }));
  }

  return nullptr;
}
std::unique_ptr<FunctionData> GeoTypes::PropagateCRS(
  BindScalarFunctionInput& input) {
  auto& context = input.GetClientContext();
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();

  return PropagateTypesInternal(context, bound_function, arguments);
}

std::unique_ptr<FunctionData> GeoTypes::PropagateCRS(
  BindAggregateFunctionInput& input) {
  auto& context = input.GetClientContext();
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();

  return PropagateTypesInternal(context, bound_function, arguments);
}

void GeoTypes::Register(BuiltinFunctions& loader) {
  loader.AddType("point_2d", GeoTypes::POINT_2D(), irs::pg::kSdbPoint2D);
  loader.AddType("point_3d", GeoTypes::POINT_3D(), irs::pg::kSdbPoint3D);
  loader.AddType("point_4d", GeoTypes::POINT_4D(), irs::pg::kSdbPoint4D);
  loader.AddType("linestring_2d", GeoTypes::LINESTRING_2D(),
                 irs::pg::kSdbLinestring2D);
  loader.AddType("linestring_3d", GeoTypes::LINESTRING_3D(),
                 irs::pg::kSdbLinestring3D);
  loader.AddType("polygon_2d", GeoTypes::POLYGON_2D(), irs::pg::kSdbPolygon2D);
  loader.AddType("polygon_3d", GeoTypes::POLYGON_3D(), irs::pg::kSdbPolygon3D);
  loader.AddType("box_2d", GeoTypes::BOX_2D(), irs::pg::kSdbBox2D);
  loader.AddType("box_2df", GeoTypes::BOX_2DF(), irs::pg::kSdbBox2DF);
}

}  // namespace duckdb
