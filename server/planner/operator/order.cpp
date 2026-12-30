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

#include "server/planner/operator/order.hpp"

#include <absl/strings/str_join.h>

namespace duckdb {

void LogicalOrder::DeriveColumnBindings(std::vector<ColumnBinding>& bindings) {
  if (HasProjectionMap()) {
    bindings = MapBindings(bindings, projection_map);
  }
}

InsertionOrderPreservingMap<std::string> LogicalOrder::ParamsToString() const {
  InsertionOrderPreservingMap<std::string> result;
  result["__order_by__"] = absl::StrJoin(
    orders, "\n", [](std::string* out, const BoundOrderByNode& order) {
      out->append(order.expression->GetName().GetIdentifierName());
    });
  SetParamsEstimatedCardinality(result);
  return result;
}

void LogicalOrder::ResolveTypes() {
  const auto child_types = children[0]->types;
  if (!HasProjectionMap()) {
    types = child_types;
  } else {
    types = MapTypes(child_types, projection_map);
  }
}

}  // namespace duckdb
