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

#include "iresearch/planner/operator/logical_extension_operator.hpp"

#include "iresearch/common/serializer/serializer.hpp"
#include "iresearch/execution/column_binding_resolver.hpp"

namespace duckdb {

void LogicalExtensionOperator::ResolveColumnBindings(
  ColumnBindingResolver& res, std::vector<ColumnBinding>& bindings) {
  // general case
  // first visit the children of this operator
  for (auto& child : children) {
    res.VisitOperator(*child);
  }
  // now visit the expressions of this operator to resolve any bound column
  // references
  for (auto& expression : expressions) {
    res.VisitExpression(&expression);
  }
  // finally update the current set of bindings to the current set of column
  // bindings
  bindings = GetColumnBindings();
}

void LogicalExtensionOperator::Serialize(Serializer& serializer) const {
  LogicalOperator::Serialize(serializer);
  serializer.WriteProperty(200, "extension_name", GetExtensionName());
}

std::string LogicalExtensionOperator::GetExtensionName() const {
  return GetName();
}

}  // namespace duckdb
