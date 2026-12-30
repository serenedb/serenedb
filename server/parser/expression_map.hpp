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

#include <functional>
#include <optional>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/kept_hash.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "server/parser/parsed_expression.hpp"
#include "server/planner/expression/expression.hpp"

namespace duckdb {

template<typename T>
class ExpressionKey {
 public:
  using absl_container_hash = irs::containers::KeptHash;

  explicit ExpressionKey(const std::type_identity_t<T>& expr,
                         std::optional<hash_t> hash = std::nullopt)
    : expr(expr), hash(hash) {}

  const T& Get() const { return expr; }
  hash_t Hash() const {
    if (!hash) {
      hash = Get().Hash();
    }
    return *hash;
  }
  //! Makes the key of a map refer to a copy that lives as long as the map
  void PointTo(const T& copy) const {
    D_ASSERT(copy.Equals(Get()));
    expr = copy;
  }

  friend bool operator==(const ExpressionKey& lhs, const ExpressionKey& rhs) {
    if (&lhs.Get() == &rhs.Get()) {
      return true;
    }
    const bool hashes_differ = lhs.hash && rhs.hash && *lhs.hash != *rhs.hash;
    return !hashes_differ && lhs.Get().Equals(rhs.Get());
  }
  template<typename H>
  friend H AbslHashValue(H state, const ExpressionKey& key) {
    return H::combine(std::move(state), key.Hash());
  }

 private:
  mutable std::reference_wrapper<const T> expr;
  mutable std::optional<hash_t> hash;
};

ExpressionKey(const Expression&, std::optional<hash_t> = std::nullopt)
  -> ExpressionKey<Expression>;
ExpressionKey(const ParsedExpression&, std::optional<hash_t> = std::nullopt)
  -> ExpressionKey<ParsedExpression>;

template<typename T>
using expression_map_t =
  irs::containers::FlatHashMap<ExpressionKey<Expression>, T>;

using expression_set_t =
  irs::containers::FlatHashSet<ExpressionKey<Expression>>;

template<typename T>
using parsed_expression_map_t =
  irs::containers::FlatHashMap<ExpressionKey<ParsedExpression>, T>;

template<typename T, typename V>
class SubexpressionMap {
  using Entries = irs::containers::FlatHashMap<ExpressionKey<T>, V>;

 public:
  V& operator[](const T& expr) {
    const auto nodes = expr.CountNodes();
    if (nodes > largest_key) {
      largest_key = nodes;
      key_sizes.resize(nodes + 1);
    }
    key_sizes[nodes] = true;
    return entries[ExpressionKey<T>(expr)];
  }

  const Entries::value_type* Find(const T& expr) const {
    const auto nodes = expr.CountNodes(largest_key);
    if (nodes > largest_key || !key_sizes[nodes]) {
      return nullptr;
    }
    const auto entry = entries.find(ExpressionKey<T>(expr));
    return entry == entries.end() ? nullptr : &*entry;
  }

  bool IsLargerThanKeys(const T& expr) const {
    return expr.CountNodes(largest_key) > largest_key;
  }

  bool empty() const { return entries.empty(); }
  size_t size() const { return entries.size(); }

 private:
  Entries entries;
  idx_t largest_key = 0;
  std::vector<bool> key_sizes;
};

}  // namespace duckdb
