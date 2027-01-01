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
#include <limits>

#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/encoding/part_bytes.hpp"

namespace irs::encoding {

void PieceSizes::Build(const byte_type* rows, size_t stride, size_t size) {
  _lasts.fill(std::numeric_limits<uint16_t>::max());
  size_t runs = 0;
  for (size_t code = 0; code != size; ++code) {
    const byte_type bytes = rows[code * stride + stride - 1];
    if (code + 1 == size || rows[(code + 1) * stride + stride - 1] != bytes) {
      CheckPart(runs != _lasts.size());
      _lasts[runs] = static_cast<uint16_t>(code);
      _sizes[runs++] = bytes;
    }
  }
  for (size_t fence = 0; fence != kFences; ++fence) {
    _fences[fence] = _lasts[fence * kOfFence + kOfFence - 1];
  }
}

template<size_t kStride>
void PieceTable::Fill(const PoolView& pool, std::span<const uint8_t> classes) {
  std::array<size_t, 256> next;
  next.fill(_size);
  for (size_t bin = 0; bin != _codes.Bins(); ++bin) {
    next[bin + 1] = _codes.FirstCode(bin);
  }
  auto* const rows = _rows.data();
  for (const auto& group : pool.Groups()) {
    if (group.first >= classes.size()) {
      break;
    }
    const size_t end = std::min<size_t>(group.end, classes.size());
    const auto* const bytes = pool.Bytes() + group.start;
    const size_t size = group.size;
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
      CheckPart(code < _size);
      _ids[code] = static_cast<uint32_t>(id);
      auto* const row = rows + code * kStride;
      __builtin_memcpy_inline(row, bytes + (id - group.first) * size, kStride);
      using Row = simd::Vec<uint8_t, kStride>;
      const uint64_t high = simd::MoveMask(simd::Load<Row>(row) > 127);
      if ((high & LowBits(size)) != 0) {
        _non_ascii.push_back(static_cast<uint16_t>(code));
      }
      row[kStride - 1] = static_cast<byte_type>(size);
    }
  }
}

void PieceTable::Build(const PoolView& pool, std::span<const uint8_t> classes,
                       const CodeBook& codes) {
  _codes = codes;
  _size = classes.size() -
          static_cast<size_t>(std::count(classes.begin(), classes.end(), 0));
  bool wide = false;
  for (const auto& group : pool.Groups()) {
    if (group.first >= classes.size() || wide) {
      break;
    }
    wide =
      group.size >= 16 &&
      std::any_of(classes.begin() + group.first,
                  classes.begin() + std::min<size_t>(group.end, classes.size()),
                  [](uint8_t kind) { return kind != 0; });
  }
  _stride = wide ? kPieceReach : 16;
  _rows.resize(_size * _stride);
  _ids.resize(_size);
  if (wide) {
    Fill<kPieceReach>(pool, classes);
  } else {
    Fill<16>(pool, classes);
  }
  _sizes.Build(_rows.data(), _stride, _size);
  for (size_t code = 0; code < _size; code += kFence) {
    _fences.push_back(_ids[code]);
  }
}

void PieceTable::CodesOf(std::span<const uint32_t> ids,
                         std::vector<uint16_t>& codes) const {
  for (size_t bin = 0; bin != _codes.Bins(); ++bin) {
    const size_t first = _codes.FirstCode(bin);
    const size_t end =
      bin + 1 == _codes.Bins() ? _size : _codes.FirstCode(bin + 1);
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
