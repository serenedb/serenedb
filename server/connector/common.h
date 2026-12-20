////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2025 SereneDB GmbH, Berlin, Germany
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

#include <cstddef>
#include <cstdint>
#include <iresearch/common/types/string_type.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector/string_vector.hpp>
#include <iresearch/utils/bit_utils.hpp>
#include <memory>
#include <span>
#include <string_view>

#include "catalog/entry/search_table.h"

namespace sdb::connector {

// Measured empirically: below 4 MiB per worker, a worker's own insert state (a
// search segment, a DuckDB batch) costs more than parallel parsing saves.
inline constexpr size_t kInsertBytesPerWorker = 4 << 20;

inline void SetString(duckdb::Vector& vector, duckdb::idx_t row,
                      std::string_view text) {
  auto* strings = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(vector);
  if (text.size() <= duckdb::string_t::INLINE_LENGTH) {
    std::construct_at(strings + row, text);
  } else {
    strings[row] = duckdb::StringVector::AddString(vector, text);
  }
}

}  // namespace sdb::connector
