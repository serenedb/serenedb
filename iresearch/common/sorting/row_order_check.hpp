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

#include <array>
#include <memory>
#include <span>
#include <vector>

#include "iresearch/common/sorting/key_columns.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/function/create_sort_key.hpp"

namespace duckdb {

class RowOrderCheck {
 public:
  struct Steps {
    idx_t up = 0;
    idx_t down = 0;
  };

  RowOrderCheck(std::span<const LogicalType> types,
                std::span<const OrderModifiers> modifiers,
                std::span<const column_t> columns, idx_t partition_keys);

  void Compare(const DataChunk& rows);

  const Steps& Partitions() const { return partitions; }
  const Steps& Orders() const { return orders; }
  Steps Rows(const bool flips_partitions) const {
    return flips_partitions
             ? Steps{partitions.down + orders.up, partitions.up + orders.down}
             : Steps{partitions.up + orders.up, partitions.down + orders.down};
  }

  idx_t BreakBegin(bool flips_partitions) const;
  bool IsPeer(const idx_t row) const { return steps[row - 1] == 0; }

 private:
  static constexpr int8_t ORDER_STEP = 1;
  static constexpr int8_t PARTITION_STEP = 2;

  struct Key {
    Key(std::span<const LogicalType> type,
        std::span<const OrderModifiers> modifiers);

    DataChunk values;
    irs::KeyColumns words;
  };

  bool HasPeers() const;
  void CompareKey(Key& key, const Vector& values, idx_t count, int8_t step);
  template<typename WordOf>
  void AddSteps(WordOf word_of, int8_t step);
  void AddTextSteps(const irs::ordering::KeyPart<irs::KeyArrays::Source>& text,
                    int8_t step);

  const std::vector<column_t> columns;
  const idx_t partition_keys;
  std::vector<std::unique_ptr<Key>> keys;
  idx_t pairs = 0;
  std::array<int8_t, STANDARD_VECTOR_SIZE> steps;
  Steps partitions;
  Steps orders;
};

}  // namespace duckdb
