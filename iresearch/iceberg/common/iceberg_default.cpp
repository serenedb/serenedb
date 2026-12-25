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

#include "iresearch/iceberg/common/iceberg_default.hpp"

#include <absl/algorithm/container.h>

#include <iresearch/common/name_lookup.hpp>
#include <iresearch/execution/expression_executor.hpp>
#include <iresearch/function/scalar/struct_functions.hpp>
#include <iresearch/iceberg/core/metadata/schema/iceberg_type.hpp>
#include <iresearch/planner/binder.hpp>
#include <iresearch/planner/expression/bound_cast_expression.hpp>
#include <iresearch/planner/expression/bound_constant_expression.hpp>
#include <iresearch/planner/expression_binder/constant_binder.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <string_view>
#include <utility>
#include <vector>

namespace sdb::remote {
namespace {

using duckdb::LogicalTypeId;

bool HoldsOnlyNull(LogicalTypeId type) noexcept {
  return type == LogicalTypeId::SQLNULL || type == LogicalTypeId::VARIANT ||
         type == LogicalTypeId::GEOMETRY;
}

const duckdb::LogicalType* TypeOfField(const duckdb::LogicalType& type,
                                       std::string_view name) {
  const auto field = duckdb::FindField(type, name);
  return field ? &duckdb::StructType::GetChildType(type, field.position)
               : nullptr;
}

duckdb::Value MappingOf(const duckdb::LogicalType& given) {
  const auto& children = duckdb::StructType::GetChildTypes(given);
  duckdb::child_list_t<duckdb::Value> fields;
  fields.reserve(children.size());
  for (const auto& [name, type] : children) {
    fields.emplace_back(name, type.id() == LogicalTypeId::STRUCT
                                ? duckdb::Value::TUPLE(
                                    {duckdb::Value{name}, MappingOf(type)})
                                : duckdb::Value{name});
  }
  return duckdb::Value::STRUCT(std::move(fields));
}

bool HasDefaultFor(const duckdb::LogicalType& given,
                   const duckdb::IcebergColumnDefinition& column) {
  return absl::c_any_of(column.GetChildren(), [&](const auto& child) {
    const auto* field = TypeOfField(given, child->name);
    if (!field) {
      return !child->GetWriteDefault().IsNull();
    }
    return field->id() == LogicalTypeId::STRUCT &&
           child->type.id() == LogicalTypeId::STRUCT &&
           HasDefaultFor(*field, *child);
  });
}

duckdb::LogicalType WithTypesOf(const duckdb::LogicalType& given,
                                const duckdb::LogicalType& type) {
  if (given.id() != LogicalTypeId::STRUCT ||
      type.id() != LogicalTypeId::STRUCT) {
    return type;
  }
  const auto& children = duckdb::StructType::GetChildTypes(given);
  duckdb::child_list_t<duckdb::LogicalType> fields;
  fields.reserve(children.size());
  for (const auto& [name, child] : children) {
    const auto field = duckdb::FindField(type, name.GetIdentifierName());
    if (!field) {
      fields.emplace_back(name, child);
      continue;
    }
    fields.emplace_back(
      duckdb::Identifier{field.name},
      WithTypesOf(child,
                  duckdb::StructType::GetChildType(type, field.position)));
  }
  return duckdb::LogicalType::STRUCT(std::move(fields));
}

duckdb::Value MissingIn(const duckdb::LogicalType& given,
                        const duckdb::IcebergColumnDefinition& column) {
  duckdb::child_list_t<duckdb::Value> missing;
  for (const auto& child : column.GetChildren()) {
    const auto* field = TypeOfField(given, child->name);
    auto value = [&] {
      if (!field) {
        return child->GetWriteDefault();
      }
      return field->id() == LogicalTypeId::STRUCT &&
                 child->type.id() == LogicalTypeId::STRUCT
               ? MissingIn(*field, *child)
               : duckdb::Value{};
    }();
    if (!field || !value.IsNull()) {
      missing.emplace_back(child->name, std::move(value));
    }
  }
  return missing.empty() ? duckdb::Value{}
                         : duckdb::Value::STRUCT(std::move(missing));
}

}  // namespace

duckdb::Value EvaluateDefault(duckdb::ClientContext& context,
                              const duckdb::ParsedExpression* expression,
                              const duckdb::LogicalType& type) {
  if (!expression) {
    return duckdb::Value{type};
  }
  const auto binder = duckdb::Binder::CreateBinder(context);
  duckdb::ConstantBinder constant{*binder, context, "DEFAULT"};
  auto copy = expression->Copy();
  const auto bound = constant.Bind(copy);
  if (!bound->IsFoldable()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("Only foldable expressions are allowed as DEFAULT values"));
  }
  const auto value =
    duckdb::ExpressionExecutor::EvaluateScalar(context, *bound);
  if (HoldsOnlyNull(type.id()) && !value.IsNull()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_TABLE_DEFINITION),
      ERR_MSG("Non-null DEFAULT values are not accepted for columns of type ",
              duckdb::IcebergTypeHelper::LogicalTypeToIcebergType(type)));
  }
  return value.DefaultCastAs(type);
}

std::unique_ptr<duckdb::Expression> FillColumn(
  duckdb::ClientContext& context, const duckdb::IcebergColumnDefinition& column,
  std::unique_ptr<duckdb::Expression> given) {
  if (!given) {
    return std::make_unique<duckdb::BoundConstantExpression>(
      column.GetWriteDefault());
  }
  const bool is_struct = given->GetReturnType().id() == LogicalTypeId::STRUCT &&
                         column.type.id() == LogicalTypeId::STRUCT;
  if (!is_struct || !HasDefaultFor(given->GetReturnType(), column)) {
    return duckdb::BoundCastExpression::AddCastToType(context, std::move(given),
                                                      column.type);
  }
  const auto type = WithTypesOf(given->GetReturnType(), column.type);
  std::vector<std::unique_ptr<duckdb::Expression>> arguments;
  arguments.reserve(4);
  arguments.push_back(duckdb::BoundCastExpression::AddCastToType(
    context, std::move(given), type));
  for (auto& value : {duckdb::Value{column.type}, MappingOf(type),
                      MissingIn(type, column)}) {
    arguments.push_back(
      std::make_unique<duckdb::BoundConstantExpression>(value));
  }
  return duckdb::RemapStructFun::GetFunction().Bind(context,
                                                    std::move(arguments));
}

}  // namespace sdb::remote
