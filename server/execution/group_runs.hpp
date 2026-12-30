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
#include <vector>

#include "iresearch/utils/typedefs.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/validity_mask.hpp"

namespace duckdb {

class GroupRuns {
 public:
  bool Find(DataChunk& chunk, idx_t most);
  DataChunk& Reduce(DataChunk& chunk, bool cheap = false);
  void Hash(DataChunk& chunk, Vector& hashes);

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
  struct MergedRows {
    const sel_t* from = nullptr;
    SelectionVector at_starts;
  };

  bool Mark(DataChunk& chunk, idx_t rows, idx_t most);

  void Slice(DataChunk& chunk);
  const SelectionVector& AtStarts(const SelectionVector& rows);

  std::vector<MergedRows> merged;
  idx_t merged_count = 0;
  validity_t bits[ValidityMask::STANDARD_ENTRY_COUNT];
  idx_t skip = 0;
  idx_t failed = 0;
};

}  // namespace duckdb
