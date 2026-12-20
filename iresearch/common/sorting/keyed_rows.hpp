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

#pragma once

#include <absl/functional/function_ref.h>

#include <cstddef>
#include <optional>
#include <span>
#include <vector>

#include "iresearch/common/allocator.hpp"
#include "iresearch/common/sorting/key_columns.hpp"
#include "iresearch/common/types.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/function/create_sort_key.hpp"
#include "iresearch/planner/bound_result_modifier.hpp"

namespace irs {

class KeyedRows {
 public:
  struct Key {
    size_t column;
    bool is_encoded;
  };

  using PayloadColumn = absl::FunctionRef<std::optional<size_t>(size_t input)>;

  KeyedRows(std::span<const duckdb::BoundOrderByNode> orders,
            std::vector<duckdb::LogicalType> payload_types,
            PayloadColumn payload_column);

  const std::vector<duckdb::LogicalType>& Types() const { return _types; }
  std::span<const Key> Keys() const { return _keys; }

  const std::vector<duckdb::LogicalType>& OrderTypes() const {
    return _order_types;
  }
  const std::vector<duckdb::OrderModifiers>& OrderModifiers() const {
    return _order_modifiers;
  }

  const std::vector<duckdb::LogicalType>& KeyTypes() const {
    return _key_types;
  }
  const std::vector<duckdb::OrderModifiers>& KeyModifiers() const {
    return _key_modifiers;
  }
  const std::vector<KeyRange>& KeyRanges() const { return _key_ranges; }

  void Initialize(duckdb::Allocator& allocator, duckdb::DataChunk& rows) const;
  void ReferenceKeys(const duckdb::DataChunk& orders, size_t payload_columns,
                     duckdb::DataChunk& rows) const;

 private:
  std::vector<duckdb::LogicalType> _types;
  std::vector<Key> _keys;
  std::vector<duckdb::LogicalType> _order_types;
  std::vector<duckdb::OrderModifiers> _order_modifiers;
  std::vector<duckdb::LogicalType> _key_types;
  std::vector<duckdb::OrderModifiers> _key_modifiers;
  std::vector<KeyRange> _key_ranges;
};

}  // namespace irs
