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
#include <optional>

#include "iresearch/common/typedefs.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/common/types/selection_vector.hpp"
#include "iresearch/common/types/validity_mask.hpp"
#include "iresearch/common/vector/flat_vector.hpp"

namespace duckdb {

class GroupRuns {
 public:
  static bool Supports(PhysicalType type);
  static std::optional<idx_t> Mark(DataChunk& groups, idx_t most,
                                   validity_t starts[]);

  std::optional<idx_t> Find(DataChunk& groups, idx_t most);
  const sel_t* Starts() const { return _starts.data(); }
  DataChunk& Groups(DataChunk& groups, idx_t runs);

  template<typename T>
  void Expand(Vector& vector, idx_t runs) const {
    auto* data = FlatVector::GetDataMutable<T>(vector);
    const auto* starts = Starts();
    for (idx_t run = runs; run-- > 0;) {
      const auto value = data[run];
      std::fill(data + starts[run], data + starts[run + 1], value);
    }
    FlatVector::SetSize(vector, count_t(starts[runs]));
  }

 private:
  std::optional<idx_t> Select(DataChunk& groups, idx_t most);

  validity_t _bits[ValidityMask::STANDARD_ENTRY_COUNT];
  SelectionVector _starts;
  DataChunk _groups;
  idx_t _skip = 0;
  idx_t _backoff = 1;
};

}  // namespace duckdb
