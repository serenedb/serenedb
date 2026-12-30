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

#include "server/function/spatial/types.hpp"

#include "iresearch/types/geometry_crs.hpp"
#include "iresearch/types/name/quoting.hpp"
#include "iresearch/types/type_visitor.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/string.hpp"
#include "server/function/aggregate_function.hpp"
#include "server/function/scalar_function.hpp"
#include "server/function/window_function.hpp"

namespace duckdb {
namespace {

bool HasGeo(const LogicalType& type) {
  return TypeVisitor::Contains(
    type, [](const LogicalType& child) { return GeoType::IsGeo(child); });
}

LogicalType WithCRS(const LogicalType& type,
                    const CoordinateReferenceSystem& crs) {
  return TypeVisitor::VisitReplace(type, [&](const LogicalType& child) {
    return GeoType::IsGeo(child) ? GeoType::WithCRS(child, crs) : child;
  });
}

void PropagateTypes(BoundSimpleFunction& function,
                    std::span<const std::unique_ptr<Expression>> arguments) {
  const CoordinateReferenceSystem* shared = nullptr;
  for (const auto& argument : arguments) {
    TypeVisitor::Contains(
      argument->GetReturnType(), [&](const LogicalType& type) {
        const auto* crs =
          GeoType::IsGeo(type) ? GeoType::GetCRS(type) : nullptr;
        if (crs && shared && !shared->SharesCoordinates(*crs)) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_DATATYPE_MISMATCH), CURSOR_POS(*argument),
            ERR_MSG(
              "Cannot call function ",
              SQLQuotedIdentifier::ToString(function.GetName()),
              " with geometries of different coordinate reference systems "
              "(CRS).\nFirst geometry type is in '",
              shared->GetNameBeside(*crs), "' which is not compatible with '",
              crs->GetNameBeside(*shared),
              "'.\n * Use 'ST_SetCRS' to explicitly override the CRS of a "
              "geometry expression, without performing a transformation.\n"));
        }
        shared = shared ? shared : crs;
        return false;
      });
  }
  if (!shared) {
    return;
  }
  const auto crs = *shared;
  for (size_t at = 0; at != arguments.size(); ++at) {
    const auto& type = arguments[at]->GetReturnType();
    const bool has_crs =
      TypeVisitor::Contains(type, [](const LogicalType& own) {
        return GeoType::IsGeo(own) && GeoType::GetCRS(own);
      });
    if (!has_crs) {
      continue;
    }
    auto& parameter = function.GetArguments()[at];
    if (HasGeo(parameter)) {
      parameter = WithCRS(parameter, crs);
    }
  }
  if (HasGeo(function.GetReturnType())) {
    function.SetReturnType(WithCRS(function.GetReturnType(), crs));
  }
}

}  // namespace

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

std::unique_ptr<FunctionData> GeoTypes::PropagateCRS(
  BindScalarFunctionInput& input) {
  PropagateTypes(input.GetBoundFunction(), input.GetArguments());
  return nullptr;
}

std::unique_ptr<FunctionData> GeoTypes::PropagateCRS(
  BindAggregateFunctionInput& input) {
  PropagateTypes(input.GetBoundFunction(), input.GetArguments());
  return nullptr;
}

std::unique_ptr<FunctionData> GeoTypes::PropagateCRS(
  BindWindowFunctionInput& input) {
  PropagateTypes(input.GetBoundFunction(), input.GetArguments());
  return nullptr;
}

}  // namespace duckdb
