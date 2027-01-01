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

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/helper.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/bound_tokens.hpp"
#include "server/planner/operator/tokens.hpp"
#include "server/planner/operator/visitor.hpp"

namespace duckdb {

enum class PlanCopyRows : uint8_t {
  MUST_MATCH,
  MAY_DIFFER,
};

//! While it is possible to copy a logical plan using `Copy()`, both, the
//! original and the copy are--by design--identical. This includes any table_idx
//! values etc. This is bad, when we try to use part of a logical plan multiple
//! times in the same plan. The LogicalOperatorDeepCopy first copies a
//! LogicalOperator, but then traverses the entire plan and replaces all table
//! indexes. We store a map from the original table index to the new index,
//! which we use in the TableBindingReplacer to correct all column accesses.
class LogicalOperatorDeepCopy : public LogicalOperatorVisitor {
 public:
  explicit LogicalOperatorDeepCopy(Binder& binder) : binder(binder) {}

  std::unique_ptr<LogicalOperator> TryDeepCopy(LogicalOperator& op,
                                               PlanCopyRows rows);

 private:
  void VisitOperator(LogicalOperator& op) override;

 private:
  // Single-field version
  void Renumber(TableIndex& field);
  template<typename T>
  void ReplaceTableIndex(LogicalOperator& op);
  // Multi-field version
  template<typename T>
  void ReplaceTableIndexMulti(LogicalOperator& op);

 private:
  Binder& binder;
  irs::containers::FlatHashMap<TableIndex, TableIndex> table_idx_replacements;
};

//! The TableBindingReplacer updates table bindings, utility for optimizers
class TableBindingReplacer : LogicalOperatorVisitor {
 public:
  explicit TableBindingReplacer(
    irs::containers::FlatHashMap<TableIndex, TableIndex>&
      table_idx_replacements)
    : table_idx_replacements(table_idx_replacements) {}

 public:
  //! Update each operator of the plan
  void VisitOperator(LogicalOperator& op) override;
  //! Visit an expression and update its column bindings
  void VisitExpression(std::unique_ptr<Expression>* expression) override;

 public:
  //! Contains all bindings that need to be updated
  const irs::containers::FlatHashMap<TableIndex, TableIndex>&
    table_idx_replacements;
};

}  // namespace duckdb
