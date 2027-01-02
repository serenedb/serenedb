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

#include "iresearch/search/offsets/root.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/vector.hpp"

namespace sdb::connector {

inline void WriteRowOffsets(duckdb::Vector& list_vec, duckdb::idx_t row_idx,
                            std::span<const irs::offsets::Range> hits) {
  const auto running =
    duckdb::ListVector::AppendList(list_vec, row_idx, hits.size() * 2);
  if (!hits.empty()) {
    auto& child = duckdb::ListVector::GetChildMutable(list_vec);
    auto* child_data = duckdb::FlatVector::GetDataMutable<int32_t>(child);
    for (size_t i = 0; i < hits.size(); ++i) {
      child_data[running + i * 2] = static_cast<int32_t>(hits[i].start);
      child_data[running + i * 2 + 1] = static_cast<int32_t>(hits[i].end);
    }
  }
}

}  // namespace sdb::connector
