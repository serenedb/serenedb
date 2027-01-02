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

#include "iresearch/utils/encoding/piece_table.hpp"

#include <algorithm>
#include <array>
#include <cstring>

#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/encoding/part_bytes.hpp"

namespace irs::encoding {

void PieceTable::Build(const PoolView& pool, std::span<const uint8_t> classes,
                       const CodeBook& codes) {
  using simd::U8x32;
  _codes = codes;
  const size_t count = classes.size() - static_cast<size_t>(std::count(
                                          classes.begin(), classes.end(), 0));
  _places.resize(count);
  _sizes.resize(count);
  _ids.resize(count);
  std::array<size_t, 256> next;
  next.fill(count);
  for (size_t bin = 0; bin != _codes.Bins(); ++bin) {
    next[bin + 1] = _codes.FirstCode(bin);
  }
  for (const auto& group : pool.Groups()) {
    if (group.first >= classes.size()) {
      break;
    }
    const size_t end = std::min<size_t>(group.end, classes.size());
    const size_t size = group.size;
    CheckPart(PiecePlace::Holds(group.start + (end - group.first) * size));
    for (size_t id = group.first; id != end; ++id) {
      if (id + 8 <= end && ReadAs<uint64_t>(classes.data() + id) == 0) {
        id += 7;
        continue;
      }
      const uint8_t kind = classes[id];
      if (kind == 0) {
        continue;
      }
      const size_t code = next[kind]++;
      CheckPart(code < count);
      const auto start =
        static_cast<uint32_t>(group.start + (id - group.first) * size);
      _ids[code] = static_cast<uint32_t>(id);
      _places[code] = {start, size};
      _sizes[code] = static_cast<uint8_t>(size);
      const uint64_t high =
        simd::MoveMask(simd::Load<U8x32>(pool.Bytes() + start) > 127);
      if ((high & LowBits(size)) != 0) {
        _non_ascii.push_back(static_cast<uint16_t>(code));
      }
      _wide = _wide || size >= 16;
    }
  }
  for (size_t code = 0; code < count; code += kFence) {
    _fences.push_back(_ids[code]);
  }
}

template<size_t kStride>
void PieceRows::Fill(const byte_type* pool, const PieceTable& table) noexcept {
  const auto* const places = table.Places();
  auto* row = _rows.data();
  for (size_t code = 0; code != table.Size(); ++code, row += kStride) {
    const auto place = places[code];
    __builtin_memcpy_inline(row, pool + place.Start(), kStride);
    row[kStride - 1] = static_cast<byte_type>(place.Size());
  }
}

void PieceRows::Build(const PoolView& pool, const PieceTable& table) {
  _stride = table.Wide() ? kPieceReach : 16;
  _rows.resize(table.Size() * _stride + kPieceReach);
  if (Wide()) {
    Fill<kPieceReach>(pool.Bytes(), table);
  } else {
    Fill<16>(pool.Bytes(), table);
  }
}

void PieceTable::CodesOf(std::span<const uint32_t> ids,
                         std::vector<uint16_t>& codes) const {
  for (size_t bin = 0; bin != _codes.Bins(); ++bin) {
    const size_t first = _codes.FirstCode(bin);
    const size_t end =
      bin + 1 == _codes.Bins() ? _ids.size() : _codes.FirstCode(bin + 1);
    auto fence = _fences.begin() + (first + kFence - 1) / kFence;
    const auto last = _fences.begin() + (end + kFence - 1) / kFence;
    for (const uint32_t id : ids) {
      fence = std::upper_bound(fence, last, id);
      const size_t to = static_cast<size_t>(fence - _fences.begin()) * kFence;
      const size_t until = std::min(to, end);
      size_t code = std::max(first, to - std::min(to, kFence));
      size_t less = 0;
      for (size_t i = code; i < until; ++i) {
        less += _ids[i] < id ? 1 : 0;
      }
      code += less;
      if (code < until && _ids[code] == id) {
        codes.push_back(static_cast<uint16_t>(code));
      }
    }
  }
}

}  // namespace irs::encoding
