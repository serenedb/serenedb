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
#include <span>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "server/execution/collection/column_data_collection.hpp"

namespace sdb::connector {

struct BatchPart {
  duckdb::idx_t batch = 0;
  uint64_t begin = 0;
  uint64_t end = 0;
};

class RowBatches {
 public:
  void Add(duckdb::optional_idx batch, uint64_t rows);
  void Append(const RowBatches& next);

  bool Empty() const noexcept { return _parts.empty(); }
  std::span<const BatchPart> Parts() const noexcept { return _parts; }

 private:
  uint64_t Rows() const noexcept {
    return _parts.empty() ? 0 : _parts.back().end;
  }

  irs::TrackedVector<BatchPart> _parts;
};

void SortByBatch(duckdb::ClientContext& context, const RowBatches& batches,
                 duckdb::ColumnDataCollection& rows);

}  // namespace sdb::connector
