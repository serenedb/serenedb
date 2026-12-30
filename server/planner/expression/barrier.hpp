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

#include <compare>
#include <optional>
#include <vector>

#include "server/planner/expression/expression.hpp"
#include "server/planner/filter/table_filter.hpp"

namespace duckdb {

//! __internal_barrier(x) returns x, but marks the expression as having an
//! effect that is observable from outside the query - it may throw an error, or
//! it may have side effects. The optimizer treats it as a barrier: a barred
//! expression is never moved to a position where it would be evaluated on rows
//! that the operators around it filter out, and it is always evaluated after
//! the filters that sit next to it. Every secure view an expression enters adds
//! a barrier around it, so an expression with more barriers comes from further
//! outside and runs after those with fewer.
struct ExpressionBarrier {
  //! Whether this expression node is a barrier
  static bool IsBarrier(const Expression& expr);
  //! How many barriers are around each other in the expression tree
  static idx_t Level(const Expression& expr);

  struct Levels {
    idx_t highest;
    idx_t lowest;

    auto operator<=>(const Levels&) const = default;
  };

  //! The levels of a scan filter: its conjuncts run from the lowest level to
  //! the highest one, and what a join adds later comes after them. Of two
  //! filters that can run one after the other, the smaller one runs first.
  //! Nothing has to wait for an optional filter, which removes only rows that
  //! others remove too
  static Levels LevelsOf(const Expression& filter);
  static Levels LevelsOf(const TableFilter& filter);
  //! Whether the expression tree contains a barrier
  static bool Contains(const Expression& expr) { return Level(expr) != 0; }
  static void Sort(std::vector<std::unique_ptr<Expression>>& filters);
  //! Whether evaluating this expression is observable from the outside, and it
  //! must therefore be wrapped in a barrier before it can be pushed into a
  //! secure view
  static bool Required(const Expression& expr) {
    return expr.CanThrow() || expr.IsVolatile() || expr.HasSubquery();
  }
  //! Wrap the given expression in a barrier. `view_condition_columns` are the
  //! columns of the table that conditions inside the view read, null when that
  //! is unknown. An expression that is a barrier already keeps those of the
  //! outer view, whose conditions include the ones of the views inside it
  static std::unique_ptr<Expression> Wrap(
    std::unique_ptr<Expression> expr,
    std::optional<std::vector<column_t>> view_condition_columns);
  //! Whether a condition on the column can come from inside the view that the
  //! expression was wrapped for, so that the expression has to run after it
  static bool WaitsFor(const Expression& expr, column_t column);
};

}  // namespace duckdb
