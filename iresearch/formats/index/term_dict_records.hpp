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

namespace irs::term_dict {

inline constexpr uint32_t kRecordAnchor = 32;
inline constexpr uint32_t kMaxRecordBits = 57;

inline constexpr byte_type kRunSingles = 1;
inline constexpr byte_type kRunMultis = 2;
inline constexpr byte_type kRunStreams = 4;
inline constexpr byte_type kRunInline = 8;
inline constexpr byte_type kRunKinds =
  kRunSingles | kRunMultis | kRunStreams | kRunInline;
inline constexpr byte_type kRunBest = 16;

inline constexpr uint32_t kStreamMinDocs = 3;
inline constexpr uint64_t kBigStream =
  doc_limits::kBlockSize - kStreamMinDocs + 1;

constexpr uint32_t PositionValues(IndexFeatures features) noexcept {
  return IsSubsetOf(IndexFeatures::Offs, features) ? 2 : 1;
}

constexpr uint32_t BigValues(IndexFeatures features) noexcept {
  return IsSubsetOf(IndexFeatures::Freq, features) ? 3 : 2;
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

  uint32_t LowerBound(uint64_t key) const noexcept {
    return key == 0 ? 0 : UpTo(key - 1);
  }

  uint32_t Find(uint64_t key) const noexcept {
    const uint32_t up_to = UpTo(key);
    return up_to != 0 && KeyAt(up_to - 1) == key ? up_to - 1 : count;
  }

  Packed keys;
  std::array<Packed, 3> values;
  uint32_t count = 0;
};

struct RunRanks {
  uint32_t record = 0;
  uint32_t multi = 0;
  uint32_t stream = 0;
};

struct RunView {
  uint32_t MultiRank(uint32_t i) const noexcept {
    return multi_bits ? RankAt(multi_bits, i) : multis == count ? i : 0;
  }
  bool Multi(uint32_t i) const noexcept {
    return multi_bits ? BitAt(multi_bits, i) : multis == count;
  }
  uint32_t StreamRank(uint32_t multi) const noexcept {
    return stream_bits         ? RankAt(stream_bits, multi)
           : streams == multis ? multi
                               : 0;
  }
  bool Stream(uint32_t multi) const noexcept {
    return stream_bits ? BitAt(stream_bits, multi) : streams == multis;
  }

  const byte_type* multi_bits = nullptr;
  const byte_type* stream_bits = nullptr;
  bool best = false;
  Packed firsts;
  Packed single_excess;
  Packed best_freqs;
  Packed best_norms;
  Packed stream_docs;
  Packed stream_holes;
  Packed stream_excess;
  Packed starts;
  Packed inline_spans;
  Packed inline_excess;
  Packed freq_anchors;
  Packed vec_starts;
  Packed lanes;
  Sparse big;
  Sparse pair_freqs;
  Sparse crossings;
  Sparse extents;
  uint64_t first_base = 0;
  uint64_t start_base = 0;
  uint64_t pos_start = 0;
  uint64_t pay_start = 0;
  uint64_t vec_base = 0;
  uint32_t count = 0;
  uint32_t multis = 0;
  uint32_t streams = 0;
  uint32_t pos_offset = 0;
};

RunView ParseRun(const byte_type* p, IndexFeatures features);

uint64_t FreqSum(const RunView& view, RunRanks from, RunRanks to) noexcept;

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
    _stream = _view.StreamRank(_multi);
    _big = kUnranked;
    _pair = kUnranked;
    _summed = false;
    Decode(meta);
    _freq = meta.freq;
  }

  void Next(PostingMeta& meta) {
    if (_i + 1 >= _view.count) [[unlikely]] {
      Corrupted("posting record");
    }
    _freq_before += _freq;
    _multi += uint32_t{_was_multi};
    _stream += uint32_t{_was_stream};
    ++_i;
    Decode(meta);
    _freq = meta.freq;
  }

  PostingPositions Positions() {
    const auto& view = _view;
    PostingPositions pos;
    if (IsSubsetOf(IndexFeatures::Pos, _features)) {
      if (!_summed) {
        _freq_before = FreqBefore();
        _summed = true;
      }
      const uint64_t at = view.pos_offset + _freq_before;
      pos.pos_offset = static_cast<uint32_t>(at % PosGroup::kPositions);
      pos.pos_start = view.pos_start;
      pos.pay_start = view.pay_start;
      if (const uint32_t up_to = view.crossings.UpTo(_i); up_to != 0) {
        pos.pos_start += view.crossings.values[0].At(up_to - 1);
        if (IsSubsetOf(IndexFeatures::Offs, _features)) {
          pos.pay_start += view.crossings.values[1].At(up_to - 1);
        }
      }
      if (pos_limits::kBlockSize < _freq) {
        const uint32_t k = view.extents.Find(_i);
        if (k == view.extents.count) [[unlikely]] {
          Corrupted("posting record");
        }
        pos.pos_extent = static_cast<uint32_t>(view.extents.values[0].At(k));
        if (IsSubsetOf(IndexFeatures::Offs, _features)) {
          pos.pay_extent = static_cast<uint32_t>(view.extents.values[1].At(k));
        }
      }
    } else if (IsSubsetOf(IndexFeatures::Vec, _features)) {
      pos.pay_start = view.vec_base + view.vec_starts.At(_i);
      pos.pos_offset = static_cast<uint32_t>(view.lanes.At(_i));
    }
    return pos;
  }

 private:
  static constexpr uint32_t kUnranked = std::numeric_limits<uint32_t>::max();

  static uint32_t Take(const Sparse& sparse, uint32_t& at, uint32_t key) {
    if (at == kUnranked) {
      at = sparse.LowerBound(key);
    }
    if (at >= sparse.count || sparse.KeyAt(at) != key) [[unlikely]] {
      Corrupted("posting record");
    }
    return at++;
  }

  uint64_t FreqBefore() const noexcept {
    const auto& view = _view;
    const uint32_t anchor = _i / kRecordAnchor;
    const uint32_t from = anchor * kRecordAnchor;
    const uint32_t multi = view.MultiRank(from);
    return (anchor == 0 ? 0 : view.freq_anchors.At(anchor - 1)) +
           FreqSum(view, {from, multi, view.StreamRank(multi)},
                   {_i, _multi, _stream});
  }

  void Decode(PostingMeta& meta) {
    const auto& view = _view;
    meta.clear();
    _was_multi = view.Multi(_i);
    _was_stream = false;
    meta.first = view.first_base + view.firsts.At(_i);
    if (!_was_multi) {
      meta.docs_count = 1;
      meta.last = meta.first;
      if (IsSubsetOf(IndexFeatures::Freq, _features)) {
        meta.freq =
          1 + static_cast<uint32_t>(view.single_excess.At(_i - _multi));
      }
      return;
    }
    if (view.best) {
      meta.best_freq = static_cast<uint32_t>(view.best_freqs.At(_multi));
      meta.best_norm = static_cast<uint32_t>(view.best_norms.At(_multi));
    }
    _was_stream = view.Stream(_multi);
    if (_was_stream) {
      DecodeStream(meta);
    } else {
      DecodeInline(meta);
    }
  }

  void DecodeStream(PostingMeta& meta) {
    const auto& view = _view;
    const bool freqs = IsSubsetOf(IndexFeatures::Freq, _features);
    const uint64_t docs = view.stream_docs.At(_stream);
    uint64_t excess = 0;
    if (docs < kBigStream) {
      meta.docs_count = static_cast<uint32_t>(docs) + kStreamMinDocs;
      if (freqs) {
        excess = view.stream_excess.At(_stream);
      }
    } else {
      if (docs != kBigStream) [[unlikely]] {
        Corrupted("posting record");
      }
      const uint32_t at = Take(view.big, _big, _stream);
      meta.index = static_cast<uint32_t>(view.big.values[0].At(at));
      meta.docs_count = doc_limits::kBlockSize + 1 +
                        static_cast<uint32_t>(view.big.values[1].At(at));
      if (freqs) {
        excess = view.big.values[2].At(at);
      }
    }
    if (freqs) {
      meta.freq = meta.docs_count + static_cast<uint32_t>(excess);
    }
    meta.last =
      meta.first + (meta.docs_count - 1) + view.stream_holes.At(_stream);
    meta.doc_start = view.start_base + view.starts.At(_stream);
    if (IsInline(meta)) [[unlikely]] {
      Corrupted("posting record");
    }
  }

  void DecodeInline(PostingMeta& meta) {
    const auto& view = _view;
    const uint32_t at = _multi - _stream;
    const uint64_t span = view.inline_spans.At(at);
    if ((span & 1) != 0) {
      const uint64_t extra = span >> 1;
      if (extra > doc_limits::kBlockSize - kStreamMinDocs) [[unlikely]] {
        Corrupted("posting record");
      }
      meta.docs_count = static_cast<uint32_t>(extra) + kStreamMinDocs;
      meta.last = meta.first + meta.docs_count - 1;
      if (IsSubsetOf(IndexFeatures::Freq, _features)) {
        meta.freq = meta.docs_count;
      }
      return;
    }
    meta.docs_count = 2;
    meta.last = meta.first + 1 + static_cast<uint32_t>(span >> 1);
    if (IsSubsetOf(IndexFeatures::Freq, _features)) {
      meta.freq = 2 + static_cast<uint32_t>(view.inline_excess.At(at));
      meta.index = meta.freq > 2
                     ? 1 + static_cast<uint32_t>(view.pair_freqs.values[0].At(
                             Take(view.pair_freqs, _pair, at)))
                     : 1;
    }
  }

  IndexFeatures _features;
  RunView _view;
  uint64_t _freq_before = 0;
  uint32_t _freq = 0;
  uint32_t _i = 0;
  uint32_t _multi = 0;
  uint32_t _stream = 0;
  uint32_t _big = kUnranked;
  uint32_t _pair = kUnranked;
  bool _was_multi = false;
  bool _was_stream = false;
  bool _summed = false;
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

  using SparseValues = std::array<uint64_t, 3>;

  struct SparseStats {
    void Add(uint64_t key, const SparseValues& values) noexcept {
      identity = identity && key == count;
      ++count;
      last_key = key;
      for (size_t v = 0; v != values.size(); ++v) {
        max[v] = std::max(max[v], values[v]);
      }
    }
    uint32_t KeyBits() const noexcept {
      return identity ? 0 : static_cast<uint32_t>(std::bit_width(last_key));
    }

    uint64_t last_key = 0;
    SparseValues max{};
    uint32_t count = 0;
    bool identity = true;
  };

  struct Stats {
    Range firsts;
    Range starts;
    Range vec_starts;
    SparseStats big;
    SparseStats pair_freqs;
    SparseStats crossings;
    SparseStats extents;
    uint64_t single_excess = 0;
    uint64_t best_freq = 0;
    uint64_t best_norm = 0;
    uint64_t stream_docs = 0;
    uint64_t stream_holes = 0;
    uint64_t stream_excess = 0;
    uint64_t inline_spans = 0;
    uint64_t inline_excess = 0;
    uint64_t pos_start = 0;
    uint64_t pay_start = 0;
    uint64_t freq = 0;
    uint64_t freq_anchor = 0;
    uint64_t last_group = 0;
    uint64_t lanes = 0;
    uint32_t count = 0;
    uint32_t multis = 0;
    uint32_t streams = 0;
    uint32_t pos_offset = 0;
  };

  void Start(IndexFeatures features, bool bounds) noexcept {
    _features = features;
    _bounds = bounds;
    Clear();
  }

  void Clear() noexcept;
  bool Empty() const noexcept { return _stats.count == 0; }
  uint64_t Bytes() const noexcept { return SizeOf(_stats); }
  struct SingleStats {
    Range firsts;
    uint64_t excess = 0;
  };

  // A record that few statistics depend on is added, and removed again if its
  // block has no place for it, without a copy of all of them.
  bool AddsInPlace(const PostingRecord& record) const noexcept {
    return record.meta.docs_count == 1 &&
           (_features & (IndexFeatures::Pos | IndexFeatures::Vec)) ==
             IndexFeatures::None;
  }
  SingleStats AddSingle(const PostingRecord& record);
  void RemoveSingle(const SingleStats& before) noexcept;
  Stats Stage(const PostingRecord& record) const;
  uint64_t SizeOf(const Stats& stats) const noexcept;
  void Commit(const PostingRecord& record, const Stats& staged);
  void Rebase(const PostingsBases& shift) noexcept;
  void Write(duckdb::WriteStream& out) const;

 private:
  struct SparseColumn {
    void Clear() noexcept {
      keys.clear();
      for (auto& column : values) {
        column.clear();
      }
    }
    void Add(uint64_t key, const SparseValues& value) {
      keys.push_back(key);
      for (size_t v = 0; v != value.size(); ++v) {
        values[v].push_back(value[v]);
      }
    }

    std::vector<uint64_t> keys;
    std::array<std::vector<uint64_t>, 3> values;
  };

  uint64_t SparseBytes(const SparseStats& stats,
                       uint32_t values) const noexcept;
  void WriteSparse(duckdb::WriteStream& out, const SparseStats& stats,
                   const SparseColumn& column, uint32_t values) const;

  IndexFeatures _features = IndexFeatures::None;
  bool _bounds = false;
  Stats _stats;
  std::vector<uint8_t> _multi_bits;
  std::vector<uint8_t> _stream_bits;
  std::vector<uint64_t> _firsts;
  std::vector<uint64_t> _single_excess;
  std::vector<uint64_t> _best_freqs;
  std::vector<uint64_t> _best_norms;
  std::vector<uint64_t> _stream_docs;
  std::vector<uint64_t> _stream_holes;
  std::vector<uint64_t> _stream_excess;
  std::vector<uint64_t> _starts;
  std::vector<uint64_t> _inline_spans;
  std::vector<uint64_t> _inline_excess;
  std::vector<uint64_t> _freq_anchors;
  std::vector<uint64_t> _vec_starts;
  std::vector<uint64_t> _lanes;
  SparseColumn _big;
  SparseColumn _pair_freqs;
  SparseColumn _crossings;
  SparseColumn _extents;
};

class BlockRecords {
 public:
  BlockRecords() { _runs.emplace_back(); }

  RecordRun& Open() noexcept { return _runs[_closed]; }

  void Start(IndexFeatures features, bool bounds) noexcept {
    _features = features;
    _bounds = bounds;
    Open().Start(features, bounds);
  }

  void Close() {
    auto& run = Open();
    if (run.Empty()) {
      return;
    }
    _bytes += run.Bytes();
    if (++_closed == _runs.size()) {
      _runs.emplace_back();
    }
    _runs[_closed].Start(_features, _bounds);
  }

  void Write(duckdb::WriteStream& out) const {
    for (size_t i = 0; i != _closed; ++i) {
      _runs[i].Write(out);
    }
  }

  void Restart() noexcept {
    SDB_ASSERT(Open().Empty());
    _closed = 0;
    _bytes = 0;
    Open().Start(_features, _bounds);
  }

  void Clear() noexcept {
    _runs.erase(_runs.begin() + 1, _runs.end());
    _runs.front().Clear();
    _closed = 0;
    _bytes = 0;
  }

  void Rebase(const PostingsBases& shift) noexcept {
    _bytes = 0;
    for (size_t i = 0; i != _closed; ++i) {
      _runs[i].Rebase(shift);
      _bytes += _runs[i].Bytes();
    }
  }

  uint64_t Bytes() const noexcept { return _bytes; }

  BlockRecords Closed() const {
    BlockRecords closed{_runs.begin(), _runs.begin() + _closed};
    closed._closed = _closed;
    closed._bytes = _bytes;
    return closed;
  }

 private:
  using Runs = std::vector<RecordRun>;

  BlockRecords(Runs::const_iterator begin, Runs::const_iterator end)
    : _runs{begin, end} {}

  Runs _runs;
  size_t _closed = 0;
  uint64_t _bytes = 0;
  IndexFeatures _features = IndexFeatures::None;
  bool _bounds = false;
};

}  // namespace irs::term_dict
