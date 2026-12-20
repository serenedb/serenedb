////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/common/sorting/keyed_rows.hpp"

#include <utility>

#include "iresearch/common/sorting/ordered_words.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"

namespace irs {

KeyedRows::KeyedRows(std::span<const duckdb::BoundOrderByNode> orders,
                     std::vector<duckdb::LogicalType> payload_types,
                     PayloadColumn payload_column)
  : _types{std::move(payload_types)} {
  _keys.reserve(orders.size());
  _order_types.reserve(orders.size());
  _order_modifiers.reserve(orders.size());
  _key_types.reserve(orders.size());
  _key_modifiers.reserve(orders.size());
  _key_ranges.reserve(orders.size());
  for (const auto& order : orders) {
    const auto& expression = *order.expression;
    const auto& type = expression.GetReturnType();
    const duckdb::OrderModifiers modifiers{order.type, order.null_order};
    _order_types.push_back(type);
    _order_modifiers.push_back(modifiers);
    if (IsEncodedKey(type)) {
      _keys.push_back({.column = _types.size(), .is_encoded = true});
      _types.push_back(duckdb::LogicalType::BLOB);
      _key_types.push_back(duckdb::LogicalType::BLOB);
      _key_modifiers.emplace_back(duckdb::OrderType::ASCENDING,
                                  duckdb::OrderByNullType::NULLS_FIRST);
      _key_ranges.push_back({.shared = {.has_text = true}});
      continue;
    }
    _key_types.push_back(type);
    _key_modifiers.push_back(modifiers);
    _key_ranges.push_back(KeyRange::Of(type, modifiers, order.stats.get()));
    std::optional<size_t> column;
    if (expression.GetExpressionType() == duckdb::ExpressionType::BOUND_REF) {
      column = payload_column(
        expression.Cast<duckdb::BoundReferenceExpression>().Index());
    }
    if (!column) {
      column = _types.size();
      _types.push_back(type);
    }
    _keys.push_back({.column = *column, .is_encoded = false});
  }
}

void KeyedRows::Initialize(duckdb::Allocator& allocator,
                           duckdb::DataChunk& rows) const {
  std::vector<bool> is_encoded(_types.size());
  for (const Key& key : _keys) {
    is_encoded[key.column] = key.is_encoded;
  }
  rows.Initialize(allocator, _types, is_encoded);
}

void KeyedRows::ReferenceKeys(const duckdb::DataChunk& orders,
                              size_t payload_columns,
                              duckdb::DataChunk& rows) const {
  for (size_t i = 0; i < _keys.size(); ++i) {
    const Key& key = _keys[i];
    if (key.is_encoded) {
      duckdb::CreateSortKeyHelpers::CreateSortKey(orders.data[i], orders.size(),
                                                  _order_modifiers[i],
                                                  rows.data[key.column]);
    } else if (key.column >= payload_columns) {
      rows.data[key.column].Reference(orders.data[i]);
    }
  }
}

}  // namespace irs
