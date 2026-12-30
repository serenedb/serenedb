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

#include "iresearch/formats/posting/block_index.hpp"

#include <algorithm>

#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/math/lower_bound.hpp"

namespace irs {
namespace {

constexpr uint32_t kWindow = 64;

template<size_t W>
IRS_FORCE_INLINE uint32_t CountLess(const uint16_t* begin,
                                    uint32_t value) noexcept {
  static_assert(W == 16);
  return simd::CountTrue(simd::Load<simd::Vec<uint16_t, W>>(begin) <
                         static_cast<uint16_t>(value));
}

}  // namespace

void BlockIndex::Reset(const byte_type* data, uint32_t blocks,
                       BlockIndexShape shape, uint8_t flags) noexcept {
  SDB_ASSERT(blocks != 0);
  SDB_ASSERT(reinterpret_cast<uintptr_t>(data) % sizeof(uint32_t) == 0);
  const uint64_t n = blocks;
  const uint64_t r = Runs(blocks);
  _blocks = blocks;
  _wide_end = (flags & kWideEnd) != 0;
  _wide_group = (flags & kWideGroup) != 0;
  _narrow = (flags & kNarrowRuns) != 0;
  SDB_ASSERT(!_narrow || !_wide_end);
  _landing_bytes = LandingBytes(shape, flags);
  _group_at = EndBytes(flags);
  _index_at = _group_at + GroupBytes(flags);
  _pay_at = _index_at + sizeof(uint16_t);
  _narrow_bounds = (flags & kNarrowBounds) != 0;
  if (_narrow) {
    _base = absl::little_endian::Load32(data);
    data += sizeof(uint32_t);
    _run_last = reinterpret_cast<const doc_id_t*>(data);
    _run_end = reinterpret_cast<const uint32_t*>(_run_last + r);
    _last16 = reinterpret_cast<const uint16_t*>(_run_end + r);
    _landing = data + 2 * sizeof(uint32_t) * r + sizeof(uint16_t) * kRun * r;
  } else {
    _last = reinterpret_cast<const doc_id_t*>(data);
    _run_last = _last + n;
    _landing = data + sizeof(uint32_t) * (n + r);
  }
  if (shape.bounds) {
    _bound = _landing + uint64_t{_landing_bytes} * (n - 1);
    _run_bound = _bound + BoundBytes(flags) * n;
  }
}

uint32_t BlockIndex::FindAfter(uint32_t from, doc_id_t target) const noexcept {
  const auto n = _blocks;
  if (_narrow) {
    return FindNarrow(from, target);
  }
  auto k = from + 1;
  if (k + kWindow <= n) {
    if (_last[k + kWindow - 1] >= target) {
      return k + CountLess<kWindow>(_last + k, target);
    }
  } else {
    while (k != n && _last[k] < target) {
      ++k;
    }
    return k;
  }
  const auto runs = Runs(n);
  auto r = k / kRun;
  while (r + kWindow <= runs && _run_last[r + kWindow - 1] < target) {
    r += kWindow;
  }
  if (r + kWindow <= runs) {
    r += CountLess<kWindow>(_run_last + r, target);
  } else {
    while (r != runs && _run_last[r] < target) {
      ++r;
    }
    if (r == runs) {
      return n;
    }
  }
  auto b = std::max(k, r * kRun);
  const auto e = std::min(n, (r + 1) * kRun);
  if (b == r * kRun && e == b + kRun) {
    return b + CountLess<kRun>(_last + b, target);
  }
  while (b != e && _last[b] < target) {
    ++b;
  }
  return b;
}

uint32_t BlockIndex::FindNarrow(uint32_t from, doc_id_t target) const noexcept {
  const auto runs = Runs(_blocks);
  auto r = from / kRun;
  if (_run_last[r] < target) {
    ++r;
    while (r + kWindow <= runs && _run_last[r + kWindow - 1] < target) {
      r += kWindow;
    }
    if (r + kWindow <= runs) {
      r += CountLess<kWindow>(_run_last + r, target);
    } else {
      while (r != runs && _run_last[r] < target) {
        ++r;
      }
      if (r == runs) {
        return _blocks;
      }
    }
  }
  const auto base = RunBase(r);
  const uint32_t rel = target > base ? target - base : 0;
  SDB_ASSERT(rel <= kNarrowSpan);
  return std::max(from, r * kRun + CountLess<kRun>(_last16 + r * kRun, rel));
}

}  // namespace irs
