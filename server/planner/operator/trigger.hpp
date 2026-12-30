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

#include "server/planner/binder.hpp"
#include "server/planner/operator/operator.hpp"

namespace duckdb {

//! LogicalTrigger represents a FOR EACH ROW trigger attached to a DML
//! statement.
//!
//! child[0] = affected rows source (CTE scan of the fired DML's returning
//! output) child[1] = trigger body (correlated subplan NEW.col refs are
//! BoundColumnRef at depth=1)
//!
//! This node is transient: a pre-decorrelation rewrite pass converts it into a
//! LogicalDependentJoin
//!  before FlattenDependentJoins::DecorrelateIndependent runs.
//!
//! Known limitations of this set-based model (from firing every row as one
//! decorrelated batch against a single snapshot, rather than iterating rows
//! sequentially):
//!  - Visibility: a firing cannot see rows written by an earlier firing in the
//!  same statement
//!    (self-accumulating bodies; cascades into another row-triggered table are
//!    rejected at bind time).
//!  - Order: rows fire in an unspecified order, and with multiple triggers each
//!  trigger fires for the whole
//!    batch before the next (not PostgreSQL's per-row A,B / A,B interleave).
//!    Observable only with order-sensitive side effects (sequences,
//!    clock_timestamp(), or reading prior firings' writes).
//! Correct semantics for all of these require per-row iterative execution (not
//! yet implemented).
class LogicalTrigger : public LogicalOperator {
 public:
  static constexpr const LogicalOperatorType TYPE =
    LogicalOperatorType::LOGICAL_TRIGGER;

 public:
  explicit LogicalTrigger(CorrelatedColumns correlated_columns_p)
    : LogicalOperator(LogicalOperatorType::LOGICAL_TRIGGER),
      correlated_columns(std::move(correlated_columns_p)) {}

  //! The NEW.col references from child[1] that correlate with child[0]
  CorrelatedColumns correlated_columns;

 protected:
  std::vector<ColumnBinding> GetColumnBindings() override {
    return GetDerivedColumnBindings();
  }
  void ResolveTypes() override { types = children[0]->types; }
  optional_ptr<LogicalOperator> GetBindingChild() override {
    return children[0].get();
  }
};

}  // namespace duckdb
