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

#include "iresearch/formats/index/term_dict_records.hpp"

#include <bit>

#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/bytes_utils.hpp"

namespace irs::term_dict {
namespace {

uint32_t Bits(uint64_t max) noexcept {
  const auto bits = static_cast<uint32_t>(std::bit_width(max));
  SDB_ASSERT(bits <= kMaxRecordBits);
  return bits;
}

uint64_t Anchors(uint64_t count) noexcept {
  return count == 0 ? 0 : (count - 1) / kRecordAnchor;
}

uint64_t InlineSpanOf(const PostingMeta& meta) noexcept {
  if (meta.docs_count == 2) {
    return Holes(meta) << 1;
  }
  SDB_ASSERT(ShapeOf(meta) == PostingShape::Range);
  return uint64_t{meta.docs_count - kStreamMinDocs} << 1 | 1;
}

RecordRun::SparseValues BigOf(const PostingMeta& meta, bool freqs) noexcept {
  SDB_ASSERT(meta.docs_count > doc_limits::kBlockSize);
  return {meta.index, meta.docs_count - (doc_limits::kBlockSize + 1),
          freqs ? meta.freq - meta.docs_count : 0};
}

}  // namespace

uint64_t FreqSum(const RunView& view, RunRanks from, RunRanks to) noexcept {
  static_assert(kBigStream + kStreamMinDocs == doc_limits::kBlockSize + 1);
  const uint32_t singles_from = from.record - from.multi;
  const uint32_t singles_to = to.record - to.multi;
  const uint32_t inline_from = from.multi - from.stream;
  const uint32_t inline_to = to.multi - to.stream;
  uint64_t sum = (singles_to - singles_from) +
                 view.single_excess.Sum(singles_from, singles_to) +
                 uint64_t{to.stream - from.stream} * kStreamMinDocs +
                 view.stream_docs.Sum(from.stream, to.stream) +
                 view.stream_excess.Sum(from.stream, to.stream) +
                 view.inline_excess.Sum(inline_from, inline_to);
  if (view.big.count != 0) {
    const uint32_t end = view.big.LowerBound(to.stream);
    for (uint32_t at = view.big.LowerBound(from.stream); at < end; ++at) {
      sum += view.big.values[1].At(at) + view.big.values[2].At(at);
    }
  }
  for (uint32_t at = inline_from; at != inline_to; ++at) {
    const uint64_t span = view.inline_spans.At(at);
    sum += (span & 1) != 0 ? (span >> 1) + kStreamMinDocs : 2;
  }
  return sum;
}

RunView ParseRun(const byte_type* p, IndexFeatures features) {
  RunView view{};
  view.count = vread<uint32_t>(p);
  const byte_type shape = *p++;
  const bool singles = (shape & kRunSingles) != 0;
  const bool multis = (shape & kRunMultis) != 0;
  const bool streams = (shape & kRunStreams) != 0;
  const bool inlines = (shape & kRunInline) != 0;
  view.best = (shape & kRunBest) != 0;
  const bool freqs = IsSubsetOf(IndexFeatures::Freq, features);
  if (view.count == 0 || (shape & ~(kRunKinds | kRunBest)) != 0 ||
      (!singles && !multis) || multis != (streams || inlines) ||
      (view.best && !multis)) [[unlikely]] {
    Corrupted("posting run");
  }
  const auto bits = [&] {
    const uint32_t value = *p++;
    if (value > kMaxRecordBits) [[unlikely]] {
      Corrupted("posting run width");
    }
    return value;
  };
  const auto sparse = [&](Sparse& column, uint32_t values) {
    column.count = vread<uint32_t>(p);
    if (column.count != 0) {
      column.keys.bits = bits();
      for (uint32_t v = 0; v != values; ++v) {
        column.values[v].bits = bits();
      }
    }
  };
  view.first_base = vread<uint64_t>(p);
  view.firsts.bits = bits();
  if (singles && freqs) {
    view.single_excess.bits = bits();
  }
  if (view.best) {
    view.best_freqs.bits = bits();
    view.best_norms.bits = bits();
  }
  if (streams) {
    view.start_base = vread<uint64_t>(p);
    view.starts.bits = bits();
    view.stream_docs.bits = bits();
    view.stream_holes.bits = bits();
    if (freqs) {
      view.stream_excess.bits = bits();
    }
    sparse(view.big, BigValues(features));
  }
  if (inlines) {
    view.inline_spans.bits = bits();
    if (freqs) {
      view.inline_excess.bits = bits();
      sparse(view.pair_freqs, 1);
    }
  }
  if (IsSubsetOf(IndexFeatures::Pos, features)) {
    view.pos_start = vread<uint64_t>(p);
    view.pos_offset = vread<uint32_t>(p);
    if (view.pos_offset >= PosGroup::kPositions) [[unlikely]] {
      Corrupted("posting run position");
    }
    if (IsSubsetOf(IndexFeatures::Offs, features)) {
      view.pay_start = vread<uint64_t>(p);
    }
    view.freq_anchors.bits = bits();
    sparse(view.crossings, PositionValues(features));
    sparse(view.extents, PositionValues(features));
  } else if (IsSubsetOf(IndexFeatures::Vec, features)) {
    view.vec_base = vread<uint64_t>(p);
    view.vec_starts.bits = bits();
    view.lanes.bits = bits();
  }

  const uint32_t count = view.count;
  if (singles && multis) {
    view.multi_bits = p;
    p += PackedBytes(count, 1);
    view.multis = RankAt(view.multi_bits, count);
    if (view.multis == 0 || view.multis == count) [[unlikely]] {
      Corrupted("posting run kinds");
    }
  } else {
    view.multis = multis ? count : 0;
  }
  if (streams && inlines) {
    view.stream_bits = p;
    p += PackedBytes(view.multis, 1);
    view.streams = RankAt(view.stream_bits, view.multis);
    if (view.streams == 0 || view.streams == view.multis) [[unlikely]] {
      Corrupted("posting run shapes");
    }
  } else {
    view.streams = streams ? view.multis : 0;
  }
  const auto column = [&](Packed& packed, uint64_t size) {
    packed.data = p;
    p += PackedBytes(size, packed.bits);
  };
  const auto sparse_data = [&](Sparse& sparse, uint32_t domain,
                               uint32_t values) {
    if (sparse.count > domain) [[unlikely]] {
      Corrupted("posting run sparse column");
    }
    column(sparse.keys, sparse.count);
    for (uint32_t v = 0; v != values; ++v) {
      column(sparse.values[v], sparse.count);
    }
  };
  const uint32_t inline_count = view.multis - view.streams;
  column(view.firsts, count);
  column(view.single_excess, count - view.multis);
  if (view.best) {
    column(view.best_freqs, view.multis);
    column(view.best_norms, view.multis);
  }
  column(view.starts, view.streams);
  column(view.stream_docs, view.streams);
  column(view.stream_holes, view.streams);
  column(view.stream_excess, view.streams);
  sparse_data(view.big, view.streams, BigValues(features));
  column(view.inline_spans, inline_count);
  column(view.inline_excess, inline_count);
  sparse_data(view.pair_freqs, inline_count, 1);
  if (IsSubsetOf(IndexFeatures::Pos, features)) {
    column(view.freq_anchors, Anchors(count));
    sparse_data(view.crossings, count, PositionValues(features));
    sparse_data(view.extents, count, PositionValues(features));
  } else if (IsSubsetOf(IndexFeatures::Vec, features)) {
    column(view.vec_starts, count);
    column(view.lanes, count);
  }
  return view;
}

void RecordRun::Clear() noexcept {
  _stats = {};
  _multi_bits.clear();
  _stream_bits.clear();
  _firsts.clear();
  _single_excess.clear();
  _best_freqs.clear();
  _best_norms.clear();
  _stream_docs.clear();
  _stream_holes.clear();
  _stream_excess.clear();
  _starts.clear();
  _inline_spans.clear();
  _inline_excess.clear();
  _freq_anchors.clear();
  _vec_starts.clear();
  _lanes.clear();
  _big.Clear();
  _pair_freqs.Clear();
  _crossings.Clear();
  _extents.Clear();
}

RecordRun::SingleStats RecordRun::AddSingle(const PostingRecord& record) {
  SDB_ASSERT(AddsInPlace(record));
  const auto& meta = record.meta;
  SDB_ASSERT(doc_limits::valid(meta.first));
  const SingleStats before{.firsts = _stats.firsts,
                           .excess = _stats.single_excess};
  ++_stats.count;
  _stats.firsts.Add(static_cast<uint32_t>(meta.first));
  _multi_bits.push_back(0);
  _firsts.push_back(static_cast<uint32_t>(meta.first));
  if (IsSubsetOf(IndexFeatures::Freq, _features)) {
    SDB_ASSERT(meta.freq != 0);
    const uint64_t excess = meta.freq - 1;
    _stats.single_excess = std::max(_stats.single_excess, excess);
    _single_excess.push_back(excess);
  }
  return before;
}

void RecordRun::RemoveSingle(const SingleStats& before) noexcept {
  --_stats.count;
  _stats.firsts = before.firsts;
  _stats.single_excess = before.excess;
  _multi_bits.pop_back();
  _firsts.pop_back();
  if (IsSubsetOf(IndexFeatures::Freq, _features)) {
    _single_excess.pop_back();
  }
}

RecordRun::Stats RecordRun::Stage(const PostingRecord& record) const {
  const auto& meta = record.meta;
  const auto& pos = record.pos;
  SDB_ASSERT(meta.docs_count != 0);
  const bool freqs = IsSubsetOf(IndexFeatures::Freq, _features);
  SDB_ASSERT(!freqs || meta.freq >= meta.docs_count);
  const uint64_t excess = freqs ? meta.freq - meta.docs_count : 0;
  Stats s = _stats;
  const uint32_t i = s.count++;
  SDB_ASSERT(doc_limits::valid(meta.first));
  s.firsts.Add(static_cast<uint32_t>(meta.first));
  if (meta.docs_count == 1) {
    s.single_excess = std::max(s.single_excess, excess);
  } else {
    const uint32_t multi = s.multis++;
    SDB_ASSERT(_bounds || (meta.best_freq == 0 && meta.best_norm == 0));
    s.best_freq = std::max<uint64_t>(s.best_freq, meta.best_freq);
    s.best_norm = std::max<uint64_t>(s.best_norm, meta.best_norm);
    if (ShapeOf(meta) == PostingShape::Stream) {
      const uint32_t stream = s.streams++;
      s.starts.Add(meta.doc_start);
      s.stream_holes = std::max(s.stream_holes, Holes(meta));
      if (meta.docs_count > doc_limits::kBlockSize) {
        s.stream_docs = std::max(s.stream_docs, kBigStream);
        s.big.Add(stream, BigOf(meta, freqs));
      } else {
        s.stream_docs =
          std::max<uint64_t>(s.stream_docs, meta.docs_count - kStreamMinDocs);
        s.stream_excess = std::max(s.stream_excess, excess);
      }
    } else {
      s.inline_spans = std::max(s.inline_spans, InlineSpanOf(meta));
      s.inline_excess = std::max(s.inline_excess, excess);
      if (meta.docs_count == 2 && meta.freq > 2) {
        SDB_ASSERT(0 < PairFreq(meta) && PairFreq(meta) < meta.freq);
        s.pair_freqs.Add(multi - s.streams, {PairFreq(meta) - 1, 0, 0});
      }
    }
  }
  if (IsSubsetOf(IndexFeatures::Pos, _features)) {
    if (i == 0) {
      s.pos_start = pos.pos_start;
      s.pay_start = pos.pay_start;
      s.pos_offset = pos.pos_offset;
    } else {
      const uint64_t at = s.pos_offset + s.freq;
      const uint64_t group = at / PosGroup::kPositions;
      const bool crossed = group != s.last_group;
      SDB_ENSURE(
        pos.pos_offset == at % PosGroup::kPositions &&
          crossed == (pos.pos_start != s.pos_start + s.crossings.max[0]) &&
          (crossed || pos.pay_start == s.pay_start + s.crossings.max[1]),
        "term dictionary: positions of a term do not follow the previous "
        "term's");
      if (crossed) {
        s.crossings.Add(i, {pos.pos_start - s.pos_start,
                            IsSubsetOf(IndexFeatures::Offs, _features)
                              ? pos.pay_start - s.pay_start
                              : 0,
                            0});
      }
      s.last_group = group;
    }
    if (i != 0 && i % kRecordAnchor == 0) {
      s.freq_anchor = s.freq;
    }
    s.freq += meta.freq;
    SDB_ASSERT((pos.pos_extent != 0) == (pos_limits::kBlockSize < meta.freq));
    if (pos.pos_extent != 0) {
      s.extents.Add(
        i,
        {pos.pos_extent,
         IsSubsetOf(IndexFeatures::Offs, _features) ? pos.pay_extent : 0, 0});
    }
  } else if (IsSubsetOf(IndexFeatures::Vec, _features)) {
    s.vec_starts.Add(pos.pay_start);
    s.lanes = std::max<uint64_t>(s.lanes, pos.pos_offset);
  }
  return s;
}

void RecordRun::Commit(const PostingRecord& record, const Stats& staged) {
  const auto& meta = record.meta;
  const auto& pos = record.pos;
  const auto& old = _stats;
  const auto& s = staged;
  SDB_ASSERT(s.count == old.count + 1);
  const uint32_t i = old.count;
  const bool freqs = IsSubsetOf(IndexFeatures::Freq, _features);
  const uint64_t excess = freqs ? meta.freq - meta.docs_count : 0;
  const bool multi = meta.docs_count != 1;
  _multi_bits.push_back(uint8_t{multi});
  _firsts.push_back(static_cast<uint32_t>(meta.first));
  if (!multi) {
    if (freqs) {
      _single_excess.push_back(excess);
    }
  } else {
    if (_bounds) {
      _best_freqs.push_back(meta.best_freq);
      _best_norms.push_back(meta.best_norm);
    }
    const bool stream = s.streams != old.streams;
    _stream_bits.push_back(uint8_t{stream});
    if (stream) {
      const bool big = s.big.count != old.big.count;
      _starts.push_back(meta.doc_start);
      _stream_holes.push_back(Holes(meta));
      _stream_docs.push_back(big ? kBigStream
                                 : meta.docs_count - kStreamMinDocs);
      if (freqs) {
        _stream_excess.push_back(big ? 0 : excess);
      }
      if (big) {
        _big.Add(s.big.last_key, BigOf(meta, freqs));
      }
    } else {
      _inline_spans.push_back(InlineSpanOf(meta));
      if (freqs) {
        _inline_excess.push_back(excess);
      }
      if (s.pair_freqs.count != old.pair_freqs.count) {
        _pair_freqs.Add(s.pair_freqs.last_key, {PairFreq(meta) - 1, 0, 0});
      }
    }
  }
  if (IsSubsetOf(IndexFeatures::Pos, _features)) {
    if (i != 0 && i % kRecordAnchor == 0) {
      _freq_anchors.push_back(old.freq);
    }
    if (s.crossings.count != old.crossings.count) {
      _crossings.Add(i, {pos.pos_start - s.pos_start,
                         IsSubsetOf(IndexFeatures::Offs, _features)
                           ? pos.pay_start - s.pay_start
                           : 0,
                         0});
    }
    if (s.extents.count != old.extents.count) {
      _extents.Add(
        i,
        {pos.pos_extent,
         IsSubsetOf(IndexFeatures::Offs, _features) ? pos.pay_extent : 0, 0});
    }
  } else if (IsSubsetOf(IndexFeatures::Vec, _features)) {
    _vec_starts.push_back(pos.pay_start);
    _lanes.push_back(pos.pos_offset);
  }
  _stats = s;
}

void RecordRun::Rebase(const PostingsBases& shift) noexcept {
  SDB_ASSERT(!IsSubsetOf(IndexFeatures::Vec, _features));
  auto& s = _stats;
  if (s.streams != 0) {
    s.starts.min += shift.doc;
    s.starts.max += shift.doc;
    for (auto& start : _starts) {
      start += shift.doc;
    }
  }
  if (IsSubsetOf(IndexFeatures::Pos, _features) && s.count != 0) {
    s.pos_start += shift.pos;
    if (IsSubsetOf(IndexFeatures::Offs, _features)) {
      s.pay_start += shift.pay;
    }
  }
}

uint64_t RecordRun::SparseBytes(const SparseStats& stats,
                                uint32_t values) const noexcept {
  uint64_t size = VSize(stats.count);
  if (stats.count != 0) {
    size += 1 + values + PackedBytes(stats.count, stats.KeyBits());
    for (uint32_t v = 0; v != values; ++v) {
      size += PackedBytes(stats.count, Bits(stats.max[v]));
    }
  }
  return size;
}

uint64_t RecordRun::SizeOf(const Stats& s) const noexcept {
  SDB_ASSERT(s.count != 0);
  const bool freqs = IsSubsetOf(IndexFeatures::Freq, _features);
  const uint32_t singles = s.count - s.multis;
  const uint32_t inlines = s.multis - s.streams;
  uint64_t size = VSize(s.count) + 1 + VSize(s.firsts.min) + 1 +
                  PackedBytes(s.count, s.firsts.Bits());
  if (singles != 0 && freqs) {
    size += 1 + PackedBytes(singles, Bits(s.single_excess));
  }
  if (s.multis != 0 && _bounds) {
    size += 2 + PackedBytes(s.multis, Bits(s.best_freq)) +
            PackedBytes(s.multis, Bits(s.best_norm));
  }
  if (s.streams != 0) {
    size += VSize(s.starts.min) + 3 + PackedBytes(s.streams, s.starts.Bits()) +
            PackedBytes(s.streams, Bits(s.stream_docs)) +
            PackedBytes(s.streams, Bits(s.stream_holes)) +
            SparseBytes(s.big, BigValues(_features));
    if (freqs) {
      size += 1 + PackedBytes(s.streams, Bits(s.stream_excess));
    }
  }
  if (inlines != 0) {
    size += 1 + PackedBytes(inlines, Bits(s.inline_spans));
    if (freqs) {
      size += 1 + PackedBytes(inlines, Bits(s.inline_excess)) +
              SparseBytes(s.pair_freqs, 1);
    }
  }
  if (singles != 0 && s.multis != 0) {
    size += PackedBytes(s.count, 1);
  }
  if (s.streams != 0 && inlines != 0) {
    size += PackedBytes(s.multis, 1);
  }
  if (IsSubsetOf(IndexFeatures::Pos, _features)) {
    size +=
      VSize(s.pos_start) + VSize(s.pos_offset) +
      (IsSubsetOf(IndexFeatures::Offs, _features) ? VSize(s.pay_start) : 0) +
      1 + PackedBytes(Anchors(s.count), Bits(s.freq_anchor)) +
      SparseBytes(s.crossings, PositionValues(_features)) +
      SparseBytes(s.extents, PositionValues(_features));
  } else if (IsSubsetOf(IndexFeatures::Vec, _features)) {
    size += VSize(s.vec_starts.min) + 2 +
            PackedBytes(s.count, s.vec_starts.Bits()) +
            PackedBytes(s.count, Bits(s.lanes));
  }
  return size;
}

void RecordRun::WriteSparse(duckdb::WriteStream& out, const SparseStats& stats,
                            const SparseColumn& column, uint32_t values) const {
  SDB_ASSERT(column.keys.size() == stats.count);
  WritePacked(out, stats.count, stats.KeyBits(),
              [&](uint64_t j) { return column.keys[j]; });
  for (uint32_t v = 0; v != values; ++v) {
    WritePacked(out, stats.count, Bits(stats.max[v]),
                [&](uint64_t j) { return column.values[v][j]; });
  }
}

void RecordRun::Write(duckdb::WriteStream& out) const {
  const auto& s = _stats;
  SDB_ASSERT(s.count != 0);
  const bool freqs = IsSubsetOf(IndexFeatures::Freq, _features);
  const uint32_t singles = s.count - s.multis;
  const uint32_t inlines = s.multis - s.streams;
  const uint32_t extras = PositionValues(_features);
  const uint32_t bigs = BigValues(_features);
  const auto width = [&](uint64_t max) {
    out.Write<byte_type>(static_cast<byte_type>(Bits(max)));
  };
  const auto packed = [&](const std::vector<uint64_t>& values, uint64_t max) {
    SDB_ASSERT(values.size() <= std::numeric_limits<uint32_t>::max());
    WritePacked(out, values.size(), Bits(max),
                [&](uint64_t j) { return values[j]; });
  };
  const auto sparse_header = [&](const SparseStats& stats, uint32_t values) {
    out.WriteVarint<uint32_t>(stats.count);
    if (stats.count != 0) {
      out.Write<byte_type>(static_cast<byte_type>(stats.KeyBits()));
      for (uint32_t v = 0; v != values; ++v) {
        out.Write<byte_type>(static_cast<byte_type>(Bits(stats.max[v])));
      }
    }
  };

  out.WriteVarint<uint32_t>(s.count);
  const bool best = s.multis != 0 && _bounds;
  out.Write<byte_type>(static_cast<byte_type>(
    (singles != 0 ? kRunSingles : 0) | (s.multis != 0 ? kRunMultis : 0) |
    (s.streams != 0 ? kRunStreams : 0) | (inlines != 0 ? kRunInline : 0) |
    (best ? kRunBest : 0)));
  out.WriteVarint<uint64_t>(s.firsts.min);
  out.Write<byte_type>(static_cast<byte_type>(s.firsts.Bits()));
  if (singles != 0 && freqs) {
    width(s.single_excess);
  }
  if (best) {
    width(s.best_freq);
    width(s.best_norm);
  }
  if (s.streams != 0) {
    out.WriteVarint<uint64_t>(s.starts.min);
    out.Write<byte_type>(static_cast<byte_type>(s.starts.Bits()));
    width(s.stream_docs);
    width(s.stream_holes);
    if (freqs) {
      width(s.stream_excess);
    }
    sparse_header(s.big, bigs);
  }
  if (inlines != 0) {
    width(s.inline_spans);
    if (freqs) {
      width(s.inline_excess);
      sparse_header(s.pair_freqs, 1);
    }
  }
  if (IsSubsetOf(IndexFeatures::Pos, _features)) {
    out.WriteVarint<uint64_t>(s.pos_start);
    out.WriteVarint<uint32_t>(s.pos_offset);
    if (IsSubsetOf(IndexFeatures::Offs, _features)) {
      out.WriteVarint<uint64_t>(s.pay_start);
    }
    out.Write<byte_type>(static_cast<byte_type>(Bits(s.freq_anchor)));
    sparse_header(s.crossings, extras);
    sparse_header(s.extents, extras);
  } else if (IsSubsetOf(IndexFeatures::Vec, _features)) {
    out.WriteVarint<uint64_t>(s.vec_starts.min);
    out.Write<byte_type>(static_cast<byte_type>(s.vec_starts.Bits()));
    out.Write<byte_type>(static_cast<byte_type>(Bits(s.lanes)));
  }

  if (singles != 0 && s.multis != 0) {
    WritePacked(out, s.count, 1, [&](uint64_t j) { return _multi_bits[j]; });
  }
  if (s.streams != 0 && inlines != 0) {
    WritePacked(out, s.multis, 1, [&](uint64_t j) { return _stream_bits[j]; });
  }
  WritePacked(out, s.count, s.firsts.Bits(),
              [&](uint64_t j) { return _firsts[j] - s.firsts.min; });
  if (freqs) {
    packed(_single_excess, s.single_excess);
  }
  if (best) {
    packed(_best_freqs, s.best_freq);
    packed(_best_norms, s.best_norm);
  }
  WritePacked(out, s.streams, s.starts.Bits(),
              [&](uint64_t j) { return _starts[j] - s.starts.min; });
  packed(_stream_docs, s.stream_docs);
  packed(_stream_holes, s.stream_holes);
  if (freqs) {
    packed(_stream_excess, s.stream_excess);
  }
  WriteSparse(out, s.big, _big, bigs);
  packed(_inline_spans, s.inline_spans);
  if (freqs) {
    packed(_inline_excess, s.inline_excess);
  }
  WriteSparse(out, s.pair_freqs, _pair_freqs, 1);
  if (IsSubsetOf(IndexFeatures::Pos, _features)) {
    WritePacked(out, _freq_anchors.size(), Bits(s.freq_anchor),
                [&](uint64_t j) { return _freq_anchors[j]; });
    WriteSparse(out, s.crossings, _crossings, extras);
    WriteSparse(out, s.extents, _extents, extras);
  } else if (IsSubsetOf(IndexFeatures::Vec, _features)) {
    WritePacked(out, s.count, s.vec_starts.Bits(),
                [&](uint64_t j) { return _vec_starts[j] - s.vec_starts.min; });
    WritePacked(out, s.count, Bits(s.lanes),
                [&](uint64_t j) { return _lanes[j]; });
  }
}

}  // namespace irs::term_dict
