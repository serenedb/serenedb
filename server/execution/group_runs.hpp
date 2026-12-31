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

#include <algorithm>

#include "iresearch/utils/typedefs.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/selection_cache.hpp"
#include "iresearch/vector/validity_mask.hpp"

namespace duckdb {

class GroupRuns {
 public:
  bool Find(DataChunk& chunk, idx_t most, bool tries_values = false);
  DataChunk& Reduce(DataChunk& chunk, idx_t repeated_eighths = 1,
                    bool tries_values = false);
  void Hash(DataChunk& chunk, Vector& hashes) { Reduce(chunk).Hash(hashes); }

  template<typename T>
  void Expand(Vector& vector) const {
    auto* data = FlatVector::GetDataMutable<T>(vector);
    const auto* begin = starts.data();
    for (idx_t run = count; run-- > 0;) {
      const auto value = data[run];
      std::fill(data + begin[run], data + begin[run + 1], value);
    }
    FlatVector::SetSize(vector, count_t(begin[count]));
  }

  idx_t count = 0;
  SelectionVector starts{STANDARD_VECTOR_SIZE};
  DataChunk groups;

 private:
  enum class Found : uint8_t {
    NOTHING,
    BY_POSITION,
    BY_VALUE,
  };

  template<bool kComparesValues>
  bool Look(DataChunk& chunk, idx_t most);
  template<bool kComparesValues>
  bool Mark(DataChunk& chunk, idx_t first, idx_t rows, idx_t most);

  MergedSelections merged;
  validity_t bits[ValidityMask::STANDARD_ENTRY_COUNT];
  idx_t skipped_rows = 0;
  idx_t failed = 0;
  Found found = Found::BY_POSITION;
};

}  // namespace duckdb
