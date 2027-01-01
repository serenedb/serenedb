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

#pragma once

#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "server/parser/tree_delete.hpp"
#include "server/planner/column_binding_map.hpp"
#include "server/planner/operator/visitor.hpp"

namespace duckdb {

//! The ColumnBindingResolver resolves ColumnBindings into base tables
//! (table_index, column_index) into physical indices into the DataChunks that
//! are used within the execution engine
class ColumnBindingResolver : public LogicalOperatorVisitor {
 public:
  explicit ColumnBindingResolver(bool verify_only = false)
    : verify_only(verify_only) {}
  ColumnBindingResolver(std::vector<ColumnBinding> bindings_p,
                        std::vector<LogicalType> types_p)
    : bindings(std::move(bindings_p)),
      types(std::move(types_p)),
      verify_only(false) {}

  void VisitOperator(LogicalOperator& op) override;

 protected:
  std::unique_ptr<Expression> VisitReplace(
    BoundColumnRefExpression& expr,
    std::unique_ptr<Expression>* expr_ptr) override;
  std::unique_ptr<Expression> VisitReplace(
    BoundFunctionExpression& expr,
    std::unique_ptr<Expression>* expr_ptr) override;

  const std::vector<ColumnBinding>& Bindings() const { return bindings; }
  const std::vector<LogicalType>& Types() const { return types; }
  optional_idx FindBinding(ColumnBinding binding);

 private:
  void SetBindings(std::vector<ColumnBinding> new_bindings,
                   std::vector<LogicalType> new_types);

  std::vector<ColumnBinding> bindings;
  std::vector<LogicalType> types;
  idx_t external_binding_updates = 0;
  bool verify_only;
  bool binding_positions_valid = false;
  column_binding_map_t<idx_t> binding_positions;
};

}  // namespace duckdb
