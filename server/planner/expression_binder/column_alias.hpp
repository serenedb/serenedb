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

#include "iresearch/utils/containers/case_insensitive_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "server/planner/expression_binder.hpp"

namespace duckdb {

class ColumnRefExpression;
struct SelectBindState;

//! A helper binder for WhereBinder and HavingBinder which support alias as a
//! columnref.
class ColumnAliasBinder {
 public:
  explicit ColumnAliasBinder(SelectBindState& bind_state)
    : bind_state(bind_state) {}

  std::unique_ptr<ParsedExpression> ResolveAlias(Binder& binder,
                                                 ColumnRefExpression& colref);
  bool BindAlias(ExpressionBinder& enclosing_binder,
                 std::unique_ptr<ParsedExpression>& expr_ptr, idx_t depth,
                 bool root_expression, BindResult& result);
  // Check if the column reference is an SELECT item alias.
  bool DoesColumnAliasExist(const Binder& binder,
                            const ColumnRefExpression& colref) const;

 private:
  SelectBindState& bind_state;
  irs::containers::FlatHashSet<idx_t> visited_select_indexes;
};

}  // namespace duckdb
