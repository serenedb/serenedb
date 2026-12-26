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

#include <span>

#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/common/types/selection_vector.hpp"
#include "iresearch/planner/bound_result_modifier.hpp"

namespace duckdb {

class RowOrderCheck {
 public:
  RowOrderCheck()
    : peers(STANDARD_VECTOR_SIZE), matches(STANDARD_VECTOR_SIZE) {}

  void Reset(const idx_t rows) {
    pairs = rows ? rows - 1 : 0;
    count = pairs;
    all = true;
  }

  idx_t KeepPeers(const Vector& values);
  idx_t Peer(const idx_t i) const { return all ? i : peers.get_index(i); }
  idx_t CountBreaks(std::span<const BoundOrderByNode> orders,
                    std::span<const column_t> order_ids, idx_t first_order,
                    const DataChunk& rows);

  idx_t BreakBegin() const { return break_begin; }

 private:
  template<typename OP>
  idx_t Compare(const Vector& values, OP&& compare);

  SelectionVector peers;
  SelectionVector matches;
  idx_t pairs = 0;
  idx_t count = 0;
  idx_t break_begin = 0;
  bool all = true;
};

}  // namespace duckdb
