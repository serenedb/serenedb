////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <array>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/types/geometry_type.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/coordinate_system.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/flat.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/privileges.hpp"
#include "server/catalog/statement/table.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/function/spatial/functions.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/info/alter_table.hpp"
#include "server/parser/info/drop.hpp"
#include "server/parser/statement/alter.hpp"
#include "server/parser/statement/drop.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/binder/statement/ddl.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {
namespace {

using sdb::catalog::AclMode;
using sdb::catalog::Kind;
using sdb::catalog::Object;

constexpr std::array kTableNames = {"catalog_name", "schema_name",
                                    "table_name"};

std::string NameOf(Binder& binder, const Object& table) {
  return absl::StrCat(binder.View().Get(table.header.parent).header.name, ".",
                      table.header.name);
}

const Object& TableNamed(Binder& binder, const QualifiedName& name) {
  const AlterTarget target{.object = ObjectName{name}};
  const auto found = FindTarget(binder, target, AclMode::Own);
  if (!found.object || found.object->header.kind != Kind::Table) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
                    ERR_MSG("\"", name.name, "\" is not a table"));
  }
  return *found.object;
}

const LogicalType& ShapesNamed(const Object& table, std::string_view name) {
  const auto& type = sdb::catalog::RequireColumn(table, name).type;
  if (type.id() != LogicalTypeId::GEOMETRY) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
                    ERR_MSG("column \"", name, "\" of relation \"",
                            table.header.name, "\" is not a geometry column"));
  }
  return type;
}

void Alter(Binder& binder, const QualifiedName& table,
           AlterTableInfo::Action action) {
  auto info = std::make_unique<AlterTableInfo>();
  info->target.object = ObjectName{table};
  info->actions.push_back(std::move(action));
  RunStatement(binder, AlterStatement{std::move(info)});
}

int32_t SridOf(const Value& argument) {
  const auto srid = std::max(0, IntegerValue::Get(argument));
  if (srid != 0 && !irs::geo::CoordinateSystem::Find(srid)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("invalid SRID: ", srid, " not found in spatial_ref_sys"));
  }
  return srid;
}

GeometryShape ShapeOf(std::string_view type, int32_t axes) {
  auto shape = GeoType::ParseShape(type);
  if (!shape) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Invalid geometry type: ", type));
  }
  if (shape->vertex == VertexType::XY && (axes == 3 || axes == 4)) {
    shape->vertex = axes == 3 ? VertexType::XYZ : VertexType::XYZM;
  }
  if (axes != static_cast<int32_t>(GetDimensions(shape->vertex))) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("A column of type ", type, " cannot have ", axes, " dimensions"));
  }
  return *shape;
}

std::string AddColumn(Binder& binder, const QualifiedName& name,
                      std::span<const Value> arguments) {
  const auto& column = StringValue::Get(arguments[0]);
  const auto srid = SridOf(arguments[1]);
  const auto& type = StringValue::Get(arguments[2]);
  const auto axes = IntegerValue::Get(arguments[3]);
  const auto table = NameOf(binder, TableNamed(binder, name));
  Alter(binder, name,
        AlterTableInfo::AddColumn{
          .column = {.name = Identifier{column},
                     .type = GeoType::WithShape(GeometryOfSrid(srid),
                                                ShapeOf(type, axes))}});
  return absl::StrCat(table, ".", column, " SRID:", srid, " TYPE:", type,
                      " DIMS:", axes, " ");
}

std::string DropColumn(Binder& binder, const QualifiedName& name,
                       std::span<const Value> arguments) {
  const auto& column = StringValue::Get(arguments[0]);
  const auto& table = TableNamed(binder, name);
  const auto written = NameOf(binder, table);
  ShapesNamed(table, column);
  Alter(binder, name,
        AlterTableInfo::DropColumn{.column = {Identifier{column}}});
  return absl::StrCat(written, ".", column, " effectively removed.");
}

std::string UpdateSrid(Binder& binder, const QualifiedName& name,
                       std::span<const Value> arguments) {
  const auto& column = StringValue::Get(arguments[0]);
  const auto srid = SridOf(arguments[1]);
  const auto& table = TableNamed(binder, name);
  const auto written = NameOf(binder, table);
  const auto shape = GeoType::GetShape(ShapesNamed(table, column));
  std::vector<std::unique_ptr<ParsedExpression>> call;
  call.push_back(std::make_unique<ColumnRefExpression>(Identifier{column}));
  call.push_back(ConstantExpression::FromValue(Value::INTEGER(srid)));
  Alter(binder, name,
        AlterTableInfo::SetColumnType{
          .column = {Identifier{column}},
          .type = GeoType::WithShape(GeometryOfSrid(srid), shape),
          .expression = std::make_shared<FunctionExpression>(
            QualifiedName{Identifier{"st_setsrid"}}, std::move(call))});
  return absl::StrCat(written, ".", column, " SRID changed to ", srid);
}

std::string DropTable(Binder& binder, const QualifiedName& name,
                      std::span<const Value>) {
  const AlterTarget target{.if_exists = true, .object = ObjectName{name}};
  const auto found = FindTarget(binder, target, AclMode::Own);
  const auto written =
    found.object ? NameOf(binder, *found.object) : name.ToString();
  RunStatement(binder,
               DropStatement{{.objects = {target.object}, .if_exists = true}});
  return absl::StrCat(written, " dropped.");
}

using Change = std::string (*)(Binder&, const QualifiedName&,
                               std::span<const Value>);

std::unique_ptr<FunctionData> BindChange(BindScalarFunctionInput& input) {
  input.GetBinder().GetStatementProperties().Writes(0);
  return nullptr;
}

template<Change CHANGE, size_t NAMES>
void Execute(DataChunk& args, ExpressionState& state, Vector& result) {
  auto& context = state.GetContext();
  const auto& call = downCast<BoundFunctionExpression>(state.expr);
  auto writer = FlatVector::Writer<string_t>(result, args.size());
  std::vector<Value> arguments;
  for (idx_t row = 0; row != args.size(); ++row) {
    arguments.clear();
    for (const auto& argument : args.data) {
      arguments.push_back(argument.GetValue(row));
    }
    if (absl::c_any_of(arguments,
                       [](const Value& value) { return value.IsNull(); })) {
      writer.WriteNull();
      continue;
    }
    QualifiedName table;
    const std::array parts = {&table.place, &table.schema, &table.name};
    for (size_t part = 0; part != NAMES; ++part) {
      *parts[parts.size() - NAMES + part] =
        Identifier{StringValue::Get(arguments[part])};
    }
    const auto binder = BinderToRun(context, call.Scope().get());
    writer.WriteValue(
      string_t{CHANGE(*binder, table, std::span{arguments}.subspan(NAMES))});
  }
}

template<Change CHANGE, size_t NAMES>
ScalarFunction OfTable(std::span<const GeoParameter> rest) {
  std::vector<GeoParameter> parameters;
  for (const auto* name : std::span{kTableNames}.template last<NAMES>()) {
    parameters.push_back({name, LogicalType::VARCHAR});
  }
  parameters.insert(parameters.end(), rest.begin(), rest.end());
  auto function = MakeGeoFunction(parameters, LogicalType::VARCHAR,
                                  Execute<CHANGE, NAMES>, BindChange);
  function.SetVolatile();
  function.SetRequiresOrderedExecution(true);
  return function;
}

template<Change CHANGE>
ScalarFunctionSet OfTables(std::span<const GeoParameter> rest) {
  ScalarFunctionSet functions;
  functions.AddFunction(OfTable<CHANGE, 1>(rest));
  functions.AddFunction(OfTable<CHANGE, 2>(rest));
  functions.AddFunction(OfTable<CHANGE, 3>(rest));
  return functions;
}

}  // namespace

ScalarFunctionSet AddGeometryColumnFun::GetFunctions() {
  const std::array<GeoParameter, 5> column = {{
    {"column_name", LogicalType::VARCHAR},
    {"srid", LogicalType::INTEGER},
    {"type", LogicalType::VARCHAR},
    {"dimension", LogicalType::INTEGER},
    {"use_typmod", LogicalType::BOOLEAN, Value::BOOLEAN(true)},
  }};
  return OfTables<AddColumn>(column);
}

ScalarFunctionSet DropGeometryColumnFun::GetFunctions() {
  const std::array<GeoParameter, 1> column = {{
    {"column_name", LogicalType::VARCHAR},
  }};
  return OfTables<DropColumn>(column);
}

ScalarFunctionSet DropGeometryTableFun::GetFunctions() {
  return OfTables<DropTable>({});
}

ScalarFunctionSet UpdateGeometrySridFun::GetFunctions() {
  const std::array<GeoParameter, 2> column = {{
    {"column_name", LogicalType::VARCHAR},
    {"srid", LogicalType::INTEGER},
  }};
  return OfTables<UpdateSrid>(column);
}

}  // namespace duckdb
