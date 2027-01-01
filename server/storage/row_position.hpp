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

#include <array>
#include <cstdint>
#include <span>

#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/debug/assert.hpp"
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

class RowPositions final {
 public:
  static constexpr uint32_t kWordDocs = irs::BitsRequired<uint64_t>();

  struct Word {
    uint64_t first = 0;
    uint64_t docs = 0;
    duckdb::idx_t end = 0;
  };

  RowPositions(const duckdb::Vector& rows, duckdb::idx_t count)
    : _count{count} {
    rows.ToUnifiedFormat(_format);
    _positions = duckdb::UnifiedVectorFormat::GetData<int64_t>(_format);
    if (_format.sel->IsSet()) {
      SDB_ASSERT(count <= _gathered.size());
      for (duckdb::idx_t i = 0; i < count; ++i) {
        _gathered[i] = _positions[_format.sel->get_index(i)];
      }
      _positions = _gathered.data();
    }
  }

  RowPositions(const RowPositions&) = delete;
  RowPositions& operator=(const RowPositions&) = delete;

  uint64_t operator[](duckdb::idx_t i) const noexcept {
    return static_cast<uint64_t>(_positions[i]);
  }

  bool IsRun(duckdb::idx_t i, duckdb::idx_t count) const noexcept {
    const auto first = (*this)[i];
    if ((*this)[i + count - 1] != first + count - 1) {
      return false;
    }
    uint64_t other = 0;
    for (duckdb::idx_t j = 0; j < count; ++j) {
      other |= (*this)[i + j] ^ (first + j);
    }
    return other == 0;
  }

  Word WordAt(duckdb::idx_t i) const noexcept {
    const auto first = (*this)[i];
    const auto shift = first % kWordDocs;
    if (i + 1 == _count || !InWord(first, i + 1)) {
      return {.first = first, .docs = uint64_t{1} << shift, .end = i + 1};
    }
    const auto rest = kWordDocs - shift;
    if (rest <= _count - i && IsRun(i, rest)) {
      return {.first = first, .docs = ~uint64_t{0} << shift, .end = i + rest};
    }
    Word word{.first = first, .end = i};
    while (word.end + kBlock <= _count &&
           InWord(first, word.end + kBlock - 1)) {
      uint64_t docs = 0;
      uint64_t other = 0;
      for (duckdb::idx_t j = 0; j < kBlock; ++j) {
        const auto position = (*this)[word.end + j];
        docs |= uint64_t{1} << position % kWordDocs;
        other |= position ^ first;
      }
      if (other >= kWordDocs) {
        break;
      }
      word.docs |= docs;
      word.end += kBlock;
    }
    for (; word.end < _count && InWord(first, word.end); ++word.end) {
      word.docs |= uint64_t{1} << (*this)[word.end] % kWordDocs;
    }
    return word;
  }

 private:
  static constexpr duckdb::idx_t kBlock = 16;

  bool InWord(uint64_t position, duckdb::idx_t i) const noexcept {
    return (*this)[i] / kWordDocs == position / kWordDocs;
  }

  duckdb::UnifiedVectorFormat _format;
  std::array<int64_t, STANDARD_VECTOR_SIZE> _gathered;
  const int64_t* _positions = nullptr;
  duckdb::idx_t _count = 0;
};

inline void FillRowPositions(uint32_t index,
                             std::span<const irs::doc_id_t> docs,
                             duckdb::Vector& out) {
  duckdb::FlatVector::SetSize(out, docs.size());
  auto* positions = duckdb::FlatVector::GetDataMutable<duckdb::row_t>(out);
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
