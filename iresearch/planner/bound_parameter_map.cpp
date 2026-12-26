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

#include "iresearch/planner/bound_parameter_map.hpp"

#include "iresearch/parser/expression/parameter_expression.hpp"
#include "iresearch/planner/expression/bound_parameter_expression.hpp"

namespace duckdb {

BoundParameterMap::BoundParameterMap(
  identifier_map_t<BoundParameterData>& parameter_data,
  optional_ptr<const identifier_map_t<LogicalType>> parameter_type_hints)
  : parameter_data(parameter_data),
    parameter_type_hints(parameter_type_hints) {}

LogicalType BoundParameterMap::GetReturnType(const Identifier& identifier) {
  D_ASSERT(!identifier.empty());
  auto it = parameter_data.find(identifier);
  if (it != parameter_data.end()) {
    return it->second.return_type;
  }
  // fall back to caller-supplied type hint (e.g. PG OID at Parse).
  if (parameter_type_hints) {
    auto hint_it = parameter_type_hints->find(identifier);
    if (hint_it != parameter_type_hints->end()) {
      return hint_it->second;
    }
  }
  return LogicalTypeId::UNKNOWN;
}

const bound_parameter_map_t& BoundParameterMap::GetParameters() {
  return parameters;
}

const identifier_map_t<BoundParameterData>&
BoundParameterMap::GetParameterData() {
  return parameter_data;
}

std::shared_ptr<BoundParameterData> BoundParameterMap::CreateOrGetData(
  const Identifier& identifier) {
  auto entry = parameters.find(identifier);
  if (entry == parameters.end()) {
    // no entry yet: create a new one
    auto data = std::make_shared<BoundParameterData>();
    data->return_type = GetReturnType(identifier);

    CreateNewParameter(identifier.GetIdentifierName(), data);
    return data;
  }
  return entry->second;
}

std::unique_ptr<BoundParameterExpression>
BoundParameterMap::BindParameterExpression(ParameterExpression& expr) {
  auto& identifier = expr.Identifier();
  D_ASSERT(!parameter_data.count(identifier));

  // No value has been supplied yet,
  // We return a shared pointer to an object that will get populated with a
  // Value later When the BoundParameterExpression gets executed, this will be
  // used to get the corresponding value
  auto param_data = CreateOrGetData(identifier);
  auto bound_expr = std::make_unique<BoundParameterExpression>(identifier);

  bound_expr->ParameterDataMutable() = param_data;
  bound_expr->SetAlias(expr.GetAlias());

  auto param_type = param_data->return_type;
  auto identifier_type = GetReturnType(identifier);

  // we found a type for this bound parameter, but now we found another
  // occurrence with the same identifier, a CAST around this consecutive
  // occurrence might swallow the unknown type of this consecutive occurrence,
  // then, if we do not rebind, we potentially have unknown data types during
  // execution
  if (identifier_type == LogicalType::UNKNOWN &&
      param_type != LogicalType::UNKNOWN) {
    rebind = true;
  }

  bound_expr->SetReturnType(identifier_type);
  return bound_expr;
}

void BoundParameterMap::CreateNewParameter(
  const std::string& id,
  const std::shared_ptr<BoundParameterData>& param_data) {
  D_ASSERT(!parameters.count(id));
  parameters.emplace(std::make_pair(id, param_data));
}

}  // namespace duckdb
