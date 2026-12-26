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

#include "connector/optimizer/wrap_unsupported_types.hpp"

#include <iresearch/planner/binder.hpp>
#include <iresearch/planner/bound_statement.hpp>
#include <iresearch/planner/expression/bound_cast_expression.hpp>
#include <iresearch/planner/expression/bound_columnref_expression.hpp>
#include <iresearch/planner/operator/logical_explain.hpp>
#include <iresearch/planner/operator/logical_projection.hpp>
#include <iresearch/planner/planner_pass.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <span>

namespace sdb::optimizer {

bool NeedsClientCast(const duckdb::LogicalType& type) {
  switch (type.id()) {
    case duckdb::LogicalTypeId::VARIANT:
      return true;
    case duckdb::LogicalTypeId::UNION:
      return true;
    case duckdb::LogicalTypeId::SQLNULL:
      return true;
    case duckdb::LogicalTypeId::LIST:
      return NeedsClientCast(duckdb::ListType::GetChildType(type));
    case duckdb::LogicalTypeId::ARRAY:
      return NeedsClientCast(duckdb::ArrayType::GetChildType(type));
    case duckdb::LogicalTypeId::TUPLE:
    case duckdb::LogicalTypeId::STRUCT:
      for (const auto& [_, field] : duckdb::StructType::GetChildTypes(type)) {
        if (NeedsClientCast(field)) {
          return true;
        }
      }
      return false;
    case duckdb::LogicalTypeId::MAP:
      return NeedsClientCast(duckdb::MapType::KeyType(type)) ||
             NeedsClientCast(duckdb::MapType::ValueType(type));
    default:
      return false;
  }
}

duckdb::LogicalType ClientCastTarget(const duckdb::LogicalType& type) {
  if (!NeedsClientCast(type)) {
    return type;
  }
  switch (type.id()) {
    case duckdb::LogicalTypeId::VARIANT:
      return duckdb::LogicalType::JSON();
    case duckdb::LogicalTypeId::UNION:
      return duckdb::LogicalType::VARCHAR;
    case duckdb::LogicalTypeId::SQLNULL:
      return duckdb::LogicalType::VARCHAR;
    case duckdb::LogicalTypeId::LIST:
      return duckdb::LogicalType::LIST(
        ClientCastTarget(duckdb::ListType::GetChildType(type)));
    case duckdb::LogicalTypeId::ARRAY:
      return duckdb::LogicalType::ARRAY(
        ClientCastTarget(duckdb::ArrayType::GetChildType(type)),
        duckdb::ArrayType::GetSize(type));
    case duckdb::LogicalTypeId::TUPLE:
    case duckdb::LogicalTypeId::STRUCT: {
      duckdb::child_list_t<duckdb::LogicalType> children;
      children.reserve(duckdb::StructType::GetChildTypes(type).size());
      for (const auto& [name, field] :
           duckdb::StructType::GetChildTypes(type)) {
        children.emplace_back(name, ClientCastTarget(field));
      }
      if (type.id() == duckdb::LogicalTypeId::TUPLE) {
        return duckdb::LogicalType::TUPLE(std::move(children));
      }
      return duckdb::LogicalType::STRUCT(std::move(children));
    }
    case duckdb::LogicalTypeId::MAP:
      return duckdb::LogicalType::MAP(
        ClientCastTarget(duckdb::MapType::KeyType(type)),
        ClientCastTarget(duckdb::MapType::ValueType(type)));
    default:
      return type;
  }
}

namespace {

bool AnyNeedsClientCast(std::span<const duckdb::LogicalType> types) {
  for (const auto& t : types) {
    if (NeedsClientCast(t)) {
      return true;
    }
  }
  return false;
}

std::unique_ptr<duckdb::LogicalOperator> WrapPlan(
  duckdb::ClientContext& context, duckdb::Binder& binder,
  std::unique_ptr<duckdb::LogicalOperator> plan) {
  plan->ResolveOperatorTypes();
  if (!AnyNeedsClientCast(plan->types)) {
    return plan;
  }
  const auto& plan_types = plan->types;
  const auto plan_bindings = plan->GetColumnBindings();
  SDB_ASSERT(plan_bindings.size() == plan_types.size());

  std::vector<std::unique_ptr<duckdb::Expression>> exprs;
  exprs.reserve(plan_bindings.size());
  for (size_t i = 0; i < plan_bindings.size(); ++i) {
    auto ref = std::make_unique<duckdb::BoundColumnRefExpression>(
      plan_types[i], plan_bindings[i]);
    if (NeedsClientCast(plan_types[i])) {
      auto cast = duckdb::BoundCastExpression::AddCastToType(
        context, std::move(ref), ClientCastTarget(plan_types[i]));
      exprs.emplace_back(std::move(cast));
    } else {
      exprs.emplace_back(std::move(ref));
    }
  }
  auto proj = std::make_unique<duckdb::LogicalProjection>(
    binder.GenerateTableIndex(), std::move(exprs));
  proj->children.emplace_back(std::move(plan));
  return proj;
}

}  // namespace

void WrapVariantOutputs(duckdb::PlannerPassInput& input,
                        duckdb::BoundStatement& statement) {
  if (!statement.plan) {
    return;
  }
  if (statement.plan->type == duckdb::LogicalOperatorType::LOGICAL_EXPLAIN) {
    auto& explain =
      irs::utils::downCast<duckdb::LogicalExplain>(*statement.plan);
    SDB_ASSERT(!explain.children.empty());
    explain.children[0]->ResolveOperatorTypes();
    if (!AnyNeedsClientCast(explain.children[0]->types)) {
      return;
    }
    explain.children[0] =
      WrapPlan(input.context, input.binder, std::move(explain.children[0]));
    explain.logical_plan_unopt =
      explain.children[0]->ToString(input.context, explain.format);
    return;
  }
  if (!AnyNeedsClientCast(statement.types)) {
    return;
  }
  auto wrapped =
    WrapPlan(input.context, input.binder, std::move(statement.plan));
  std::vector<duckdb::LogicalType> new_types;
  new_types.reserve(statement.types.size());
  for (const auto& t : statement.types) {
    new_types.emplace_back(NeedsClientCast(t) ? ClientCastTarget(t) : t);
  }
  statement.plan = std::move(wrapped);
  statement.types = std::move(new_types);
}

}  // namespace sdb::optimizer
