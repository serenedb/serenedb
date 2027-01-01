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
  explicit SmallBatches(const std::vector<bool>& columns,
                        bool starts_at_once = false);

  template<typename Scan>
  void Next(const duckdb::ClientContext& context, duckdb::DataChunk& batch,
            const Scan& scan) {
    if (_held != 0) {
      Release(batch);
      return;
    }
    do {
      scan();
      if (_held == 0 && batch.size() > kSmallBatch) {
        _in_a_row = 0;
        return;
      }
    } while (Collect(context, batch));
  }

 private:
  static constexpr duckdb::idx_t kSmallBatch =
    duckdb::CachingPhysicalOperator::CACHE_THRESHOLD;

  bool Collect(const duckdb::ClientContext& context, duckdb::DataChunk& batch);
  void Release(duckdb::DataChunk& batch);
  duckdb::idx_t Append(duckdb::DataChunk& batch);
  void Swap(duckdb::DataChunk& batch);

  uint32_t _held = 0;
  uint32_t _in_a_row;
  uint32_t _seen;
  uint32_t _first;
  const std::vector<bool>* _columns;
  uint32_t _before = 0;
  duckdb::DataChunk _rows;
};

}  // namespace sdb::connector
