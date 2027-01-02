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

#include "server/planner/bound_parameter_map.hpp"

#include <memory>
#include <utility>

#include "iresearch/utils/debug/assert.hpp"
#include "server/parser/expression/parameter.hpp"
#include "server/planner/expression/parameter.hpp"

namespace duckdb {

LogicalType BoundParameterMap::GetReturnType(
  const Identifier& identifier) const {
  const auto it = arguments.find(identifier);
  return it == arguments.end() ? Hint(identifier) : it->second.return_type;
}

LogicalType BoundParameterMap::Hint(const Identifier& identifier) const {
  SDB_ASSERT(!identifier.empty());
  const auto it = hints.find(identifier);
  return it == hints.end() ? LogicalTypeId::UNKNOWN : it->second;
}

std::unique_ptr<BoundParameterExpression>
BoundParameterMap::BindParameterExpression(ParameterExpression& expr) {
  const auto& identifier = expr.Identifier();
  SDB_ASSERT(!arguments.contains(identifier));
  auto identifier_type = Hint(identifier);
  const auto [it, inserted] = bindings.try_emplace(identifier);
  auto& data = it->second;
  if (inserted) {
    data = std::make_shared<BoundParameterData>();
    data->return_type = identifier_type;
  } else if (identifier_type == LogicalType::UNKNOWN &&
             data->return_type != LogicalType::UNKNOWN) {
    rebind = true;
  }
  auto bound_expr = std::make_unique<BoundParameterExpression>(identifier);
  bound_expr->ParameterDataMutable() = data;
  bound_expr->SetAlias(expr.GetAlias());
  bound_expr->SetReturnType(std::move(identifier_type));
  return bound_expr;
}

}  // namespace duckdb
