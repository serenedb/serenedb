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

#include "server/remote/iceberg/planning/equality_delete_columns.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <utility>

#include "server/function/builtin/lookup.hpp"
#include "server/function/scalar/struct/functions.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/operator.hpp"
#include "server/planner/expression/reference.hpp"

namespace duckdb {
namespace {

void Visit(std::span<const MultiFileColumnDefinition> columns,
           absl::FunctionRef<void(int32_t, const IcebergColumnPath&)> visit,
           IcebergColumnPath& path) {
  for (idx_t i = 0; i < columns.size(); i++) {
    path.push_back(i);
    if (!columns[i].identifier.IsNull()) {
      visit(columns[i].GetIdentifierFieldId(), path);
    }
    Visit(columns[i].children, visit, path);
    path.pop_back();
  }
}

std::unique_ptr<Expression> Extract(
  ClientContext& context, std::span<const MultiFileColumnDefinition> columns,
  std::span<const idx_t> path) {
  std::unique_ptr<Expression> field =
    std::make_unique<BoundReferenceExpression>(columns[path[0]].type, path[0]);
  for (const auto child : path.subspan(1)) {
    std::vector<std::unique_ptr<Expression>> arguments;
    arguments.push_back(std::move(field));
    arguments.push_back(std::make_unique<BoundConstantExpression>(
      Value::BIGINT(static_cast<int64_t>(child + 1))));
    field = BindBuiltinScalarFunction(context, StructExtractAtFun::Name,
                                      std::move(arguments));
  }
  return field;
}

}  // namespace

void IcebergEqualityDeleteColumns::ForEachFieldId(
  std::span<const MultiFileColumnDefinition> columns,
  absl::FunctionRef<void(int32_t, const IcebergColumnPath&)> visit) {
  IcebergColumnPath path;
  Visit(columns, visit, path);
}

std::vector<std::reference_wrapper<const IcebergColumnDefinition>>
IcebergEqualityDeleteColumns::PathOf(const IcebergTableSchema& schema,
                                     int32_t field_id) {
  const auto index = schema.TryGetColumnIndexByFieldId(field_id);
  std::vector<std::reference_wrapper<const IcebergColumnDefinition>> path{
    *schema.columns[index->GetPrimaryIndex()]};
  for (const auto& child : index->GetChildIndexes()) {
    const auto& parent = path.back().get();
    if (parent.type.id() != LogicalTypeId::STRUCT) {
      return {};
    }
    path.push_back(*parent.GetChild(child.GetPrimaryIndex()));
  }
  return path;
}

void IcebergEqualityDeleteColumns::Add(
  std::vector<MultiFileColumnDefinition>& columns,
  std::span<const std::reference_wrapper<const IcebergColumnDefinition>> path) {
  auto* siblings = &columns;
  for (idx_t depth = 0; depth < path.size(); depth++) {
    const auto& field = path[depth].get();
    auto column = absl::c_find_if(
      *siblings, [&](const MultiFileColumnDefinition& candidate) {
        return candidate.GetIdentifierFieldId() == field.id;
      });
    if (column == siblings->end()) {
      auto added = depth + 1 == path.size()
                     ? field.GetMultiFileColumnDefinition()
                     : MultiFileColumnDefinition(field.name, field.type);
      added.name = Identifier(absl::StrCat("r", field.id));
      added.identifier = Value::INTEGER(field.id);
      siblings->push_back(std::move(added));
      column = std::prev(siblings->end());
    }
    siblings = &column->children;
  }
}

void IcebergEqualityDeleteColumns::Finish(MultiFileColumnDefinition& column) {
  if (column.type.id() == LogicalTypeId::STRUCT) {
    child_list_t<LogicalType> fields;
    fields.reserve(column.children.size());
    for (auto& child : column.children) {
      Finish(child);
      fields.emplace_back(child.name, child.type);
    }
    column.type = LogicalType::STRUCT(std::move(fields));
  }
  column.default_expression = ConstantExpression::FromValue(Value(column.type));
}

std::unique_ptr<Expression> IcebergEqualityDeleteColumns::Read(
  ClientContext& context, std::span<const MultiFileColumnDefinition> columns,
  int32_t field_id) {
  std::vector<std::unique_ptr<Expression>> places;
  ForEachFieldId(columns, [&](int32_t id, const IcebergColumnPath& path) {
    if (id == field_id) {
      places.push_back(Extract(context, columns, path));
    }
  });
  SDB_ASSERT(!places.empty());
  if (places.size() == 1) {
    return std::move(places.front());
  }
  auto any = std::make_unique<BoundOperatorExpression>(
    ExpressionType::OPERATOR_COALESCE, places.front()->GetReturnType());
  any->GetChildrenMutable() = std::move(places);
  return any;
}

}  // namespace duckdb
