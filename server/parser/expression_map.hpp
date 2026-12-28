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

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "server/parser/parsed_expression.hpp"
#include "server/planner/expression/expression.hpp"

namespace duckdb {

class Expression;

template<typename T>
struct ExpressionHashFunction {
  using skip_absl_hash_eq_consistent = void;
  uint64_t operator()(const std::reference_wrapper<const T>& expr) const {
    return (uint64_t)expr.get().Hash();
  }
};

template<typename T>
struct ExpressionEquality {
  using skip_absl_hash_eq_consistent = void;
  bool operator()(const std::reference_wrapper<const T>& a,
                  const std::reference_wrapper<const T>& b) const {
    return a.get().Equals(b.get());
  }
};

template<typename T>
struct HashedExpression {
  std::reference_wrapper<const T> expr;
  hash_t hash;
};

template<typename T>
struct HashedExpressionHash {
  using skip_absl_hash_eq_consistent = void;
  hash_t operator()(const HashedExpression<T>& key) const { return key.hash; }
};

template<typename T>
struct HashedExpressionEquality {
  using skip_absl_hash_eq_consistent = void;
  bool operator()(const HashedExpression<T>& a,
                  const HashedExpression<T>& b) const {
    return &a.expr.get() == &b.expr.get() ||
           (a.hash == b.hash && a.expr.get().Equals(b.expr.get()));
  }
};

template<typename T, typename V>
using hashed_expression_map_t =
  irs::containers::FlatHashMap<HashedExpression<T>, V, HashedExpressionHash<T>,
                               HashedExpressionEquality<T>>;

template<typename T>
using hashed_expression_set_t =
  irs::containers::FlatHashSet<HashedExpression<T>, HashedExpressionHash<T>,
                               HashedExpressionEquality<T>>;

template<typename T>
using expression_map_t =
  irs::containers::FlatHashMap<std::reference_wrapper<const Expression>, T,
                               ExpressionHashFunction<Expression>,
                               ExpressionEquality<Expression>>;

using expression_set_t =
  irs::containers::FlatHashSet<std::reference_wrapper<const Expression>,
                               ExpressionHashFunction<Expression>,
                               ExpressionEquality<Expression>>;

template<typename T>
using parsed_expression_map_t =
  irs::containers::FlatHashMap<std::reference_wrapper<const ParsedExpression>,
                               T, ExpressionHashFunction<ParsedExpression>,
                               ExpressionEquality<ParsedExpression>>;

using parsed_expression_set_t =
  irs::containers::FlatHashSet<std::reference_wrapper<const ParsedExpression>,
                               ExpressionHashFunction<ParsedExpression>,
                               ExpressionEquality<ParsedExpression>>;

}  // namespace duckdb
