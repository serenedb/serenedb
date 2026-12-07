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

#include <absl/base/internal/endian.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstdint>
#include <limits>
#include <vector>

#include "iresearch/formats/index/term_dict_format.hpp"
#include "iresearch/formats/posting/common.hpp"
#include "iresearch/formats/posting_meta.hpp"
#include "iresearch/index/index_features.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/bytes_utils.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs::term_dict {

inline constexpr uint32_t kRecordAnchor = 32;
inline constexpr uint32_t kMaxRecordBits = 57;

inline constexpr byte_type kRunSingles = 1;
inline constexpr byte_type kRunMultis = 2;
inline constexpr byte_type kRunKinds = kRunSingles | kRunMultis;

constexpr uint32_t PositionValues(IndexFeatures features) noexcept {
  return IsSubsetOf(IndexFeatures::Offs, features) ? 2 : 1;
}

struct Packed {
  IRS_FORCE_INLINE uint64_t At(uint64_t i) const noexcept {
    const uint64_t bit = i * bits;
    return absl::little_endian::Load64(data + bit / 8) >> (bit % 8) &
           ((uint64_t{1} << bits) - 1);
  }

  uint64_t Sum(uint64_t from, uint64_t to) const noexcept {
    uint64_t sum = 0;
    if (bits != 0) {
      for (; from != to; ++from) {
        sum += At(from);
      }
    }
    return sum;
  }

  const byte_type* data = nullptr;
  uint32_t bits = 0;
};

IRS_FORCE_INLINE inline bool BitAt(const byte_type* bits, uint32_t i) noexcept {
  return (bits[i / 8] >> (i % 8) & 1) != 0;
}

IRS_FORCE_INLINE inline uint32_t RankAt(const byte_type* bits,
                                        uint32_t i) noexcept {
  uint32_t rank = 0;
  for (; i >= 64; i -= 64, bits += sizeof(uint64_t)) {
    rank +=
      static_cast<uint32_t>(std::popcount(absl::little_endian::Load64(bits)));
  }
  return rank +
         static_cast<uint32_t>(std::popcount(absl::little_endian::Load64(bits) &
                                             ((uint64_t{1} << i) - 1)));
}

struct Sparse {
  IRS_FORCE_INLINE uint64_t KeyAt(uint32_t j) const noexcept {
    return keys.bits == 0 ? j : keys.At(j);
  }

  uint32_t UpTo(uint64_t key) const noexcept {
    if (keys.bits == 0) {
      return static_cast<uint32_t>(std::min<uint64_t>(key + 1, count));
    }
    uint32_t lo = 0;
    uint32_t hi = count;
    while (lo < hi) {
      const uint32_t mid = lo + (hi - lo) / 2;
      if (keys.At(mid) <= key) {
        lo = mid + 1;
      } else {
        hi = mid;
      }
    }
    return lo;
  }

  uint32_t Find(uint64_t key) const noexcept {
    const uint32_t up_to = UpTo(key);
    return up_to != 0 && KeyAt(up_to - 1) == key ? up_to - 1 : count;
  }

  Packed keys;
  std::array<Packed, 2> values;
  uint32_t count = 0;
};

struct RunView {
  uint32_t MultiRank(uint32_t i) const noexcept {
    return multi_bits ? RankAt(multi_bits, i) : multis == count ? i : 0;
  }
  bool Multi(uint32_t i) const noexcept {
    return multi_bits ? BitAt(multi_bits, i) : multis == count;
  }

  const byte_type* multi_bits = nullptr;
  Packed singles;
  Packed docs;
  Packed excess;
  Packed starts;
  Packed freq_anchors;
  Packed vec_starts;
  Packed lanes;
  Sparse big;
  Sparse crossings;
  Sparse extents;
  uint64_t single_base = 0;
  uint64_t start_base = 0;
  uint64_t pos_start = 0;
  uint64_t pay_start = 0;
  uint64_t vec_base = 0;
  uint32_t count = 0;
  uint32_t multis = 0;
  uint32_t pos_offset = 0;
};

RunView ParseRun(const byte_type* p, IndexFeatures features);

class RecordDecoder {
 public:
  explicit RecordDecoder(IndexFeatures features) noexcept
    : _features{features} {}

  void Reset(const byte_type* run) { _view = ParseRun(run, _features); }

  void Seek(uint32_t i, PostingMeta& meta) {
    if (i >= _view.count) [[unlikely]] {
      Corrupted("posting record");
    }
    _i = i;
    _multi = _view.MultiRank(i);
    if (IsSubsetOf(IndexFeatures::Pos, _features)) {
      const uint32_t anchor = i / kRecordAnchor;
      const uint32_t from = anchor * kRecordAnchor;
      const uint32_t multi = _view.MultiRank(from);
      _freq = (anchor == 0 ? 0 : _view.freq_anchors.At(anchor - 1)) +
              (i - from) + (_multi - multi) + _view.docs.Sum(multi, _multi) +
              _view.excess.Sum(from, i);
    }
    Decode(meta);
  }

  void Next(PostingMeta& meta) {
    if (_i + 1 >= _view.count) [[unlikely]] {
      Corrupted("posting record");
    }
    _freq += _last_freq;
    _multi += uint32_t{_was_multi};
    ++_i;
    Decode(meta);
  }

 private:
  void Decode(PostingMeta& meta) {
    const auto& view = _view;
    meta.clear();
    _was_multi = view.Multi(_i);
    if (_was_multi) {
      meta.docs_count = static_cast<uint32_t>(view.docs.At(_multi)) + 2;
      meta.doc_start = view.start_base + view.starts.At(_multi);
      if (meta.docs_count > doc_limits::kBlockSize) {
        const uint32_t j = view.big.Find(_multi);
        if (j == view.big.count) [[unlikely]] {
          Corrupted("posting record");
        }
        meta.doc_delta = static_cast<uint32_t>(view.big.values[0].At(j));
      }
    } else {
      meta.docs_count = 1;
      meta.doc_delta =
        static_cast<uint32_t>(view.single_base + view.singles.At(_i - _multi));
    }
    if (IsSubsetOf(IndexFeatures::Freq, _features)) {
      meta.freq = meta.docs_count + static_cast<uint32_t>(view.excess.At(_i));
    }
    _last_freq = meta.freq;
    if (IsSubsetOf(IndexFeatures::Pos, _features)) {
      const uint64_t at = view.pos_offset + _freq;
      meta.pos_offset = static_cast<uint16_t>(at % PosGroup::kPositions);
      meta.pos_start = view.pos_start;
      meta.pay_start = view.pay_start;
      if (const uint32_t up_to = view.crossings.UpTo(_i); up_to != 0) {
        meta.pos_start += view.crossings.values[0].At(up_to - 1);
        if (IsSubsetOf(IndexFeatures::Offs, _features)) {
          meta.pay_start += view.crossings.values[1].At(up_to - 1);
        }
      }
      if (meta.freq > pos_limits::kBlockSize) {
        const uint32_t j = view.extents.Find(_i);
        if (j == view.extents.count) [[unlikely]] {
          Corrupted("posting record");
        }
        meta.pos_extent = static_cast<uint32_t>(view.extents.values[0].At(j));
        if (IsSubsetOf(IndexFeatures::Offs, _features)) {
          meta.pay_extent = static_cast<uint32_t>(view.extents.values[1].At(j));
        }
      }
    } else if (IsSubsetOf(IndexFeatures::Vec, _features)) {
      meta.pay_start = view.vec_base + view.vec_starts.At(_i);
      meta.pos_offset = static_cast<uint16_t>(view.lanes.At(_i));
    }
  }

  IndexFeatures _features;
  RunView _view;
  uint64_t _freq = 0;
  uint32_t _i = 0;
  uint32_t _multi = 0;
  uint32_t _last_freq = 0;
  bool _was_multi = false;
};

class RecordRun {
 public:
  struct Range {
    void Add(uint64_t value) noexcept {
      min = std::min(min, value);
      max = std::max(max, value);
    }
    uint32_t Bits() const noexcept {
      return min > max ? 0 : static_cast<uint32_t>(std::bit_width(max - min));
    }

    uint64_t min = std::numeric_limits<uint64_t>::max();
    uint64_t max = 0;
  };

  struct SparseStats {
    void Add(uint64_t key, uint64_t v0, uint64_t v1) noexcept {
      identity = identity && key == count;
      ++count;
      last_key = key;
      max[0] = std::max(max[0], v0);
      max[1] = std::max(max[1], v1);
    }
    uint32_t KeyBits() const noexcept {
      return identity ? 0 : static_cast<uint32_t>(std::bit_width(last_key));
    }

    uint64_t last_key = 0;
    std::array<uint64_t, 2> max{};
    uint32_t count = 0;
    bool identity = true;
  };

  struct Stats {
    Range singles;
    Range starts;
    Range vec_starts;
    SparseStats big;
    SparseStats crossings;
    SparseStats extents;
    uint64_t docs = 0;
    uint64_t excess = 0;
    uint64_t pos_start = 0;
    uint64_t pay_start = 0;
    uint64_t freq = 0;
    uint64_t freq_anchor = 0;
    uint64_t last_group = 0;
    uint64_t lanes = 0;
    uint32_t count = 0;
    uint32_t multis = 0;
    uint32_t pos_offset = 0;
  };

  struct Offsets {
    size_t multi_bits = 0;
    size_t singles = 0;
    size_t docs = 0;
    size_t excess = 0;
    size_t starts = 0;
    size_t freq_anchors = 0;
    size_t vec_starts = 0;
    size_t lanes = 0;
    size_t big = 0;
    size_t crossings = 0;
    size_t extents = 0;
  };

  struct Run {
    Stats stats;
    Offsets from;
    IndexFeatures features = IndexFeatures::None;
  };

  explicit RecordRun(TrackedAllocator<> alloc);

  void Start(IndexFeatures features) noexcept {
    _features = features;
    _stats = {};
    _from = Ends();
  }

  void Clear() noexcept;
  bool Empty() const noexcept { return _stats.count == 0; }
  uint64_t Bytes() const noexcept { return SizeOf(_stats); }
  Run Current() const noexcept {
    return {.stats = _stats, .from = _from, .features = _features};
  }
  Stats Stage(const PostingMeta& meta) const;
  uint64_t SizeOf(const Stats& stats) const noexcept;
  void Commit(const PostingMeta& meta, const Stats& staged);
  void Write(duckdb::WriteStream& out) const { Write(out, Current()); }
  void Write(duckdb::WriteStream& out, const Run& run) const;

 private:
  struct SparseColumn {
    explicit SparseColumn(TrackedAllocator<> alloc)
      : keys{alloc},
        values{
          TrackedVector<uint64_t>{alloc},
          TrackedVector<uint64_t>{alloc},
        } {}

    void Clear() noexcept {
      keys.clear();
      values[0].clear();
      values[1].clear();
    }
    void Add(uint64_t key, uint64_t v0, uint64_t v1) {
      keys.push_back(key);
      values[0].push_back(v0);
      values[1].push_back(v1);
    }

    TrackedVector<uint64_t> keys;
    std::array<TrackedVector<uint64_t>, 2> values;
  };

  Offsets Ends() const noexcept;
  uint64_t SparseBytes(const SparseStats& stats,
                       uint32_t values) const noexcept;
  void WriteSparse(duckdb::WriteStream& out, const SparseStats& stats,
                   const SparseColumn& column, size_t from,
                   uint32_t values) const;

  IndexFeatures _features = IndexFeatures::None;
  Stats _stats;
  Offsets _from;
  TrackedVector<uint8_t> _multi_bits;
  TrackedVector<uint64_t> _singles;
  TrackedVector<uint64_t> _docs;
  TrackedVector<uint64_t> _excess;
  TrackedVector<uint64_t> _starts;
  TrackedVector<uint64_t> _freq_anchors;
  TrackedVector<uint64_t> _vec_starts;
  TrackedVector<uint64_t> _lanes;
  SparseColumn _big;
  SparseColumn _crossings;
  SparseColumn _extents;
};

class BlockRecords {
 public:
  explicit BlockRecords(TrackedAllocator<> alloc)
    : _open{alloc}, _closed{alloc} {}

  RecordRun& Open() noexcept { return _open; }

  void Start(IndexFeatures features) noexcept {
    _features = features;
    _open.Start(features);
  }

  void Close() {
    if (_open.Empty()) {
      return;
    }
    _bytes += _open.Bytes();
    _closed.push_back(_open.Current());
    _open.Start(_features);
  }

  void Write(duckdb::WriteStream& out) const {
    for (const auto& run : _closed) {
      _open.Write(out, run);
    }
  }

  void Restart() noexcept {
    SDB_ASSERT(_open.Empty());
    _closed.clear();
    _bytes = 0;
    _open.Clear();
    _open.Start(_features);
  }

  void Clear() noexcept {
    _open.Clear();
    _closed.clear();
    _bytes = 0;
  }

  uint64_t Bytes() const noexcept { return _bytes; }

 private:
  RecordRun _open;
  TrackedVector<RecordRun::Run> _closed;
  uint64_t _bytes = 0;
  IndexFeatures _features = IndexFeatures::None;
};

}  // namespace irs::term_dict
