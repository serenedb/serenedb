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

#include <cstdint>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/execution/operator.hpp"

namespace sdb::connector {

class SmallBatches {
 public:
  explicit SmallBatches(const std::vector<bool>& columns);

  template<typename Scan>
  void Next(const duckdb::ClientContext& context, duckdb::DataChunk& batch,
            const Scan& scan) {
    if (_large) {
      Release(batch);
      return;
    }
    do {
      scan();
    } while (batch.size() != 0 && Keep(batch) && !context.IsInterrupted());
    if (batch.size() == 0) {
      Release(batch);
    }
  }

 private:
  static constexpr duckdb::idx_t kSmallBatch =
    duckdb::CachingPhysicalOperator::CACHE_THRESHOLD;

  bool Keep(duckdb::DataChunk& batch) {
    const bool small = batch.size() <= kSmallBatch;
    _seen += small;
    _recent_large = static_cast<uint8_t>(_recent_large << 1 | !small);
    if (_held == 0 && (_recent_large != 0 || _seen <= _first)) {
      return false;
    }
    return _columns && Collect(batch);
  }

  bool Collect(duckdb::DataChunk& batch);
  void Release(duckdb::DataChunk& batch);
  duckdb::idx_t Append(duckdb::DataChunk& batch);
  void Swap(duckdb::DataChunk& batch);

  uint32_t _seen = 0;
  uint32_t _first;
  uint32_t _held = 0;
  uint8_t _recent_large = 0;
  bool _large = false;
  const std::vector<bool>* _columns;
  uint32_t _before = 0;
  duckdb::DataChunk _rows;
};

}  // namespace sdb::connector
