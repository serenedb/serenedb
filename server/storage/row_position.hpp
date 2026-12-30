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

#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/meta/type_limits.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/vector.hpp"

namespace sdb::connector {

inline constexpr uint32_t kRowPositionDocBits = 32;
inline constexpr uint64_t kRowPositionDocMask =
  (uint64_t{1} << kRowPositionDocBits) - 1;

inline uint64_t MakeRowPosition(uint32_t index, uint32_t doc) noexcept {
  return uint64_t{index} << kRowPositionDocBits | doc;
}

inline uint32_t RowPositionIndex(uint64_t position) noexcept {
  return static_cast<uint32_t>(position >> kRowPositionDocBits);
}

inline irs::doc_id_t RowPositionDoc(uint64_t position) noexcept {
  return position & kRowPositionDocMask;
}

inline void FillRowPositions(uint32_t index,
                             std::span<const irs::doc_id_t> docs,
                             duckdb::Vector& out, duckdb::idx_t at = 0) {
  duckdb::FlatVector::SetSize(out, at + docs.size());
  auto* positions = duckdb::FlatVector::GetDataMutable<duckdb::row_t>(out) + at;
  for (size_t i = 0; i < docs.size(); ++i) {
    positions[i] = static_cast<duckdb::row_t>(MakeRowPosition(index, docs[i]));
  }
}

inline void FillRowPositions(uint32_t index, irs::doc_id_t first,
                             const duckdb::SelectionVector* sel,
                             duckdb::idx_t count, duckdb::Vector& out) {
  if (!sel) {
    out.Sequence(static_cast<duckdb::row_t>(MakeRowPosition(index, first)), 1,
                 count);
    return;
  }
  duckdb::FlatVector::SetSize(out, count);
  auto* positions = duckdb::FlatVector::GetDataMutable<duckdb::row_t>(out);
  for (duckdb::idx_t i = 0; i < count; ++i) {
    positions[i] = static_cast<duckdb::row_t>(MakeRowPosition(
      index, first + static_cast<irs::doc_id_t>(sel->get_index(i))));
  }
}

}  // namespace sdb::connector
