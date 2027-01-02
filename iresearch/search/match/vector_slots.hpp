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

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <cstdint>
#include <limits>
#include <memory>
#include <span>
#include <tuple>
#include <utility>

#include "iresearch/analysis/token_attributes.hpp"
#include "iresearch/formats/ann_entries.hpp"
#include "iresearch/formats/ivf/quantizer.hpp"
#include "iresearch/formats/ivf/reader.hpp"
#include "iresearch/formats/posting_meta.hpp"
#include "iresearch/formats/term_reader.hpp"
#include "iresearch/index/segment/reader.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/io/cache/input_file_reader.hpp"
#include "iresearch/search/bitset/window.hpp"
#include "iresearch/search/lead/posting_docs.hpp"
#include "iresearch/search/plan/resolve.hpp"
#include "iresearch/search/plan/scored_context.hpp"
#include "iresearch/search/probe/impl.hpp"
#include "iresearch/search/queries/vector_similarity.hpp"
#include "iresearch/search/scorers/column_collector.hpp"
#include "iresearch/search/scorers/score_args.hpp"
#include "iresearch/search/scorers/score_function.hpp"
#include "iresearch/search/scorers/scorer.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/containers/fixed.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/distance/array_kernels.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/meta/attribute_provider.hpp"
#include "iresearch/utils/meta/empty.hpp"
#include "iresearch/utils/meta/type_limits.hpp"
#include "iresearch/vector/flat.hpp"

namespace irs::detail {

class VectorBlockReader {
 public:
  VectorBlockReader(const duckdb::InputFile& file,
                    const PayloadBlockSetting& setting) noexcept
    : _in{file},
      _record_size{setting.record_size},
      _alignment{setting.alignment} {
    SDB_ASSERT(std::has_single_bit(_alignment));
    SDB_ASSERT(_alignment <= __STDCPP_DEFAULT_NEW_ALIGNMENT__);
  }

  void Reset(uint64_t base_offset) noexcept { _base = base_offset; }

  void ReadAheadUntil(uint64_t records) {
    _in.ReadAheadUntil(_base + records * _record_size);
  }

  std::span<const byte_type> Read(size_t index, size_t count, size_t group) {
    const uint64_t offset = _base + static_cast<uint64_t>(index) * _record_size;
    size_t bytes = count * size_t{_record_size};
    _in.Seek(offset);
    const auto* view = _in.Peek(bytes);
    if (!view) {
      bytes = std::min(count, group) * size_t{_record_size};
      view = _in.Peek(bytes);
      if (view) {
        bytes = _in.Available() / bytes * bytes;
      } else {
        _pin = _in.Pin(offset, bytes);
        view = _pin.Ptr();
      }
    }
    SDB_ASSERT(reinterpret_cast<uintptr_t>(view) % _alignment == 0);
    return {view, bytes};
  }

  uint32_t Records(std::span<const byte_type> block) const noexcept {
    return static_cast<uint32_t>(block.size() / _record_size);
  }

 private:
  duckdb::InputFileReader _in;
  duckdb::FilePin _pin;
  uint64_t _base = 0;
  uint32_t _record_size;
  uint32_t _alignment;
};

inline constexpr score_t kMissingDistance = __builtin_nanf("0x3a7c5");

inline bool IsMissingDistance(score_t distance) noexcept {
  return std::bit_cast<uint32_t>(std::abs(distance)) ==
         std::bit_cast<uint32_t>(kMissingDistance);
}

inline void NullMissingDistances(duckdb::Vector& distances,
                                 duckdb::idx_t count) {
  const std::span values{duckdb::FlatVector::GetData<score_t>(distances),
                         count};
  if (absl::c_count_if(values, IsMissingDistance) == 0) {
    return;
  }
  auto& validity = duckdb::FlatVector::ValidityMutable(distances);
  validity.Initialize(count);
  for (duckdb::idx_t i = 0; i != count; ++i) {
    if (IsMissingDistance(values[i])) {
      validity.SetInvalid(i);
    }
  }
}

inline bool MayHaveNullRows(const ColumnReader& column) {
  return (column.HasValidity() || column.InMemory()) &&
         column.MergedStatistics().CanHaveNull();
}

struct RawRecipe {
  const ColumnReader* column = nullptr;
  const SegmentReader* reader = nullptr;
  std::span<const float> query;
  uint32_t d = 0;
  VectorMetric metric = VectorMetric::L2Sqr;
  float rescore_width = 0.f;
};

class RawVectorReader {
 public:
  RawVectorReader(const ColumnReader& vector_column,
                  const SegmentReader& col_reader, uint32_t d)
    : _read_ctx{col_reader, true},
      _vreader{vector_column, _read_ctx},
      _column{&vector_column},
      _d{d},
      _in_memory{vector_column.InMemory()} {}

  explicit RawVectorReader(const RawRecipe& recipe)
    : RawVectorReader{*recipe.column, *recipe.reader, recipe.d} {
    SetQuery(recipe.query, recipe.metric);
  }

  void SetQuery(std::span<const float> query, VectorMetric metric) {
    _query.assign(query.begin(), query.end());
    _dist = ResolveScoringDistance(metric);
  }

  void SetMaxSim(std::span<const float> queries, const AnnEntries& entries) {
    SDB_ASSERT(queries.size() % _d == 0);
    _query.assign(queries.begin(), queries.end());
    _entries = &entries;
  }

  score_t MaxSim(doc_id_t doc) { return MaxSim(doc, _query); }

  score_t MaxSim(doc_id_t doc, std::span<const float> queries) {
    SDB_ASSERT(_entries && queries.size() % _d == 0);
    if (_entries->Invalid(doc)) [[unlikely]] {
      duckdb::ThrowMaxSimNullDocument();
    }
    const auto row = static_cast<uint32_t>(doc);
    auto entry = _entries->First(row);
    const auto end = _entries->End(row);
    if (entry == end) {
      return kMissingDistance;
    }
    _best.assign(queries.size() / _d, std::numeric_limits<float>::lowest());
    while (entry < end) {
      size_t got = 0;
      const auto* run = ReadSome(entry, end - entry, got);
      SDB_ASSERT(got != 0 && got <= end - entry);
      duckdb::MaxSimAccumulate(queries.data(), _best.size(),
                               reinterpret_cast<const float*>(run), got, _d,
                               _best.data());
      entry += static_cast<uint32_t>(got);
    }
    return duckdb::MaxSimSum(_best.data(), _best.size());
  }

  void Hint(std::span<const doc_id_t> docs) noexcept {
    if (_entries) {
      for (const auto doc : docs) {
        PrefetchRow(doc);
      }
      return;
    }
    for (size_t i = 0; i < docs.size();) {
      const size_t run = ConsecutiveRunLength(docs, i);
      HintRun(docs[i], run);
      i += run;
    }
  }

  void ComputeDistances(std::span<const doc_id_t> docs,
                        std::span<score_t> out) {
    SDB_ASSERT(out.size() >= docs.size());
    if (_entries) {
      for (size_t i = 0; i < docs.size(); ++i) {
        out[i] = MaxSim(docs[i]);
      }
      return;
    }
    SDB_ASSERT(_dist);
    if (docs.size() > 1) {
      Hint(docs);
    }
    const auto* q = reinterpret_cast<const byte_type*>(_query.data());
    for (size_t i = 0; i < docs.size();) {
      size_t run = ConsecutiveRunLength(docs, i);
      if (run == 1 && i + 2 < docs.size()) {
        PrefetchRow(docs[i + 2]);
      }
      while (run != 0) {
        size_t got = 0;
        const auto* base = ReadSome(docs[i], run, got);
        SDB_ASSERT(got != 0 && got <= run);
        const size_t stride = _d * sizeof(float);
        constexpr size_t kAhead = 2;
        for (size_t k = 0; k < got; ++k) {
          if (k + kAhead < got) {
            const auto* ahead = base + (k + kAhead) * stride;
            for (size_t off = 0; off < stride; off += 64) {
              __builtin_prefetch(ahead + off, 0, 3);
            }
          }
          out[i + k] = _dist(q, base + k * stride, _d);
        }
        i += got;
        run -= got;
      }
    }
  }

  const float* Row(doc_id_t doc) {
    size_t got = 0;
    return reinterpret_cast<const float*>(ReadSome(doc, 1, got));
  }

  score_t ComputeDistance(doc_id_t doc, const byte_type* row) {
    if (_entries) {
      return MaxSim(doc);
    }
    SDB_ASSERT(_dist);
    if (!row) {
      size_t got = 0;
      row = ReadSome(doc, 1, got);
    }
    return _dist(reinterpret_cast<const byte_type*>(_query.data()), row, _d);
  }

  template<int Locality = 3>
  const byte_type* PrefetchRow(uint32_t doc) noexcept {
    if (_in_memory) {
      return nullptr;
    }
    if (_entries) {
      const auto row = static_cast<uint32_t>(doc);
      const auto first = _entries->First(row);
      HintRun(first, _entries->End(row) - first);
      return nullptr;
    }
    const auto* child = _column->Child();
    const uint64_t elem = doc * _d;
    const auto w = child->Locate(elem, _win);
    const auto& blocks = child->DataBlocks();
    if (w.block >= blocks.size()) {
      return nullptr;
    }
    const auto& m = blocks[w.block];
    const uint64_t span = _d * sizeof(float);
    SDB_ASSERT(elem >= w.begin && elem < w.end);
    if (m.codec->type != duckdb::CompressionType::COMPRESSION_UNCOMPRESSED ||
        elem + _d > w.end) {
      return nullptr;
    }
    const uint64_t off = m.file_offset + (elem - w.begin) * sizeof(float);
    if (const auto* file = _read_ctx.File()) {
      file->Hint(off, span);
    }
    const auto* q = _read_ctx.TryReadStable(off, span);
    if (!q) {
      return nullptr;
    }
    for (uint64_t o = 0; o < span; o += 64) {
      __builtin_prefetch(reinterpret_cast<const char*>(q) + o, 0, Locality);
    }
    return reinterpret_cast<const byte_type*>(q);
  }

  void PromoteRow(const byte_type* row) const noexcept {
    const uint64_t span = _d * sizeof(float);
    for (uint64_t o = 0; o < span; o += 64) {
      __builtin_prefetch(reinterpret_cast<const char*>(row) + o, 0, 3);
    }
  }

 private:
  void HintRun(uint32_t first, size_t count) noexcept {
    const auto* file = _read_ctx.File();
    if (_in_memory || !file) {
      return;
    }
    const auto* child = _column->Child();
    const uint64_t elem = first * _d;
    const auto w = child->Locate(elem, _win);
    const auto& blocks = child->DataBlocks();
    if (w.block >= blocks.size()) {
      return;
    }
    const auto& m = blocks[w.block];
    SDB_ASSERT(elem >= w.begin && elem < w.end && count != 0);
    if (m.codec->type != duckdb::CompressionType::COMPRESSION_UNCOMPRESSED) {
      return;
    }
    const uint64_t end = std::min<uint64_t>(elem + count * _d, w.end);
    file->Hint(m.file_offset + (elem - w.begin) * sizeof(float),
               (end - elem) * sizeof(float));
  }

  const byte_type* ReadSome(uint32_t first, size_t count, size_t& got) {
    if (_in_memory) {
      got = count;
      return reinterpret_cast<const byte_type*>(
        _vreader.ReadDocBatch(first, count));
    }
    const auto* child = _column->Child();
    SDB_ASSERT(child);
    const uint64_t elem = first * _d;
    _win = child->Locate(elem, _win);
    const auto window = _win;
    const auto& blocks = child->DataBlocks();
    const auto& meta = blocks[window.block];
    SDB_ASSERT(elem >= window.begin && elem < window.end);
    if (meta.codec->type == duckdb::CompressionType::COMPRESSION_UNCOMPRESSED) {
      const uint64_t want = elem + count * _d;
      uint64_t end = window.end;
      for (auto w = window; end < want;) {
        const auto next = child->Locate(end, w);
        if (next.block == w.block || next.begin != end) {
          break;
        }
        const auto& m = blocks[next.block];
        if (m.codec->type !=
              duckdb::CompressionType::COMPRESSION_UNCOMPRESSED ||
            m.file_offset !=
              meta.file_offset + (next.begin - window.begin) * sizeof(float)) {
          break;
        }
        end = next.end;
        w = next;
        _win = next;
      }
      const size_t fit = (end - elem) / _d;
      if (fit != 0) {
        got = std::min(count, fit);
        const size_t bytes = got * _d * sizeof(float);
        const uint64_t offset =
          meta.file_offset + (elem - window.begin) * sizeof(float);
        if (const auto* p = _read_ctx.TryReadStable(offset, bytes)) {
          SDB_ASSERT(reinterpret_cast<uintptr_t>(p) % alignof(float) == 0);
          return reinterpret_cast<const byte_type*>(p);
        }
        _buf.resize(bytes);
        _read_ctx.Read(
          offset, reinterpret_cast<duckdb::data_ptr_t>(_buf.data()), bytes);
        return _buf.data();
      }
      got = 1;
      return reinterpret_cast<const byte_type*>(
        _vreader.ReadDocBatch(first, 1));
    }
    got = count;
    return reinterpret_cast<const byte_type*>(
      _vreader.ReadDocBatch(first, count));
  }

  ReadContext _read_ctx;
  irs::BlockWindow _win{};
  IvfVectorReader _vreader;
  const ColumnReader* _column;
  TrackedVector<byte_type> _buf;
  VectorDistanceFn _dist = nullptr;
  TrackedVector<float> _query;
  TrackedVector<float> _best;
  const AnnEntries* _entries = nullptr;
  uint64_t _d;
  bool _in_memory;
};

struct AcceptAll {
  static constexpr bool kAll = true;

  static bool Inside(score_t, score_t) noexcept { return true; }
};

template<bool Inclusive>
struct RadiusGate {
  static constexpr bool kAll = false;

  static bool Inside(score_t distance, score_t edge) noexcept {
    bool res = distance > edge;
    if constexpr (Inclusive) {
      res |= distance == edge;
    }
    return res;
  }
};

class ClusterScorer {
 public:
  static constexpr uint32_t kRun = doc_limits::kBlockSize;

  void Start(const PayloadBlockSetting& setting, uint32_t lane, uint32_t docs,
             std::span<QuantizerReader* const> readers) {
    SDB_ASSERT(setting.group_size != 0);
    SDB_ASSERT(lane < setting.group_size);
    SDB_ASSERT(!readers.empty());
    _readers = readers;
    _group = setting.group_size;
    _lane = lane;
    _end = lane + docs;
    _records = static_cast<uint32_t>(setting.RecordCount(_end));
    _cached_first = 0;
    _cached_end = 0;
    if (const auto size = 2 * readers.size() * _group; _cache.size() < size) {
      _cache.resize(size);
    }
    if (readers.size() > 1) {
      readers.front()->StartBlocks(readers);
    }
  }

  uint32_t Records() const noexcept { return _records; }

  void TrackErrors() noexcept { _errors = true; }

  void Score(VectorBlockReader& pay, uint32_t base, uint32_t len,
             std::span<const score_t> floors, score_t* out, score_t* err) {
    SDB_ASSERT(len <= kRun);
    SDB_ASSERT(floors.size() == _readers.size());
    uint32_t lane = _lane + base;
    SDB_ASSERT(lane + len <= _end);
    const auto advance = [&](uint32_t records) {
      lane += records;
      out += records;
      err += records;
      len -= records;
    };
    if (lane % _group != 0) {
      advance(ServeGroup(pay, lane, len, floors, out, err));
    }
    for (uint32_t full = len / _group * _group; full != 0;) {
      const auto block = pay.Read(lane, full, _group);
      const uint32_t records = pay.Records(block);
      ScoreBlock(block, records, floors, out, err, kRun);
      advance(records);
      full -= records;
    }
    if (len == 0) {
      return;
    }
    if (GroupRecords(lane) == len) {
      ScoreBlock(pay.Read(lane, len, _group), len, floors, out, err, kRun);
      return;
    }
    ServeGroup(pay, lane, len, floors, out, err);
  }

 private:
  uint32_t GroupRecords(uint32_t first) const noexcept {
    return std::min(first + _group, _records) - first;
  }

  void ScoreBlock(std::span<const byte_type> block, uint32_t records,
                  std::span<const score_t> floors, score_t* out, score_t* err,
                  size_t stride) {
    if (_readers.size() == 1) {
      _readers.front()->ComputeBlock(block, floors.front(), out);
    } else {
      _readers.front()->ComputeBlocks(_readers, block, floors, out, stride);
    }
    if (_errors) {
      for (size_t i = 0; i < _readers.size(); ++i) {
        _readers[i]->BlockErrors(block, {out + i * stride, records},
                                 err + i * stride);
      }
    }
  }

  uint32_t ServeGroup(VectorBlockReader& pay, uint32_t lane, uint32_t len,
                      std::span<const score_t> floors, score_t* out,
                      score_t* err) {
    score_t* scores = _cache.data();
    score_t* errors = scores + _readers.size() * _group;
    if (lane < _cached_first || lane >= _cached_end) {
      const uint32_t first = lane / _group * _group;
      const uint32_t records = GroupRecords(first);
      ScoreBlock(pay.Read(first, records, _group), records, floors, scores,
                 errors, _group);
      _cached_first = first;
      _cached_end = first + std::min(records, _end - first);
    }
    const uint32_t take = std::min(len, _cached_end - lane);
    const uint32_t from = lane - _cached_first;
    for (size_t i = 0; i < _readers.size(); ++i) {
      std::copy_n(scores + i * _group + from, take, out + i * kRun);
      if (_errors) {
        std::copy_n(errors + i * _group + from, take, err + i * kRun);
      }
    }
    return take;
  }

  std::span<QuantizerReader* const> _readers;
  TrackedVector<score_t> _cache;
  uint32_t _group = 0;
  uint32_t _lane = 0;
  uint32_t _end = 0;
  uint32_t _records = 0;
  uint32_t _cached_first = 0;
  uint32_t _cached_end = 0;
  bool _errors = false;
};

template<typename InputType, typename Gate>
class VectorCluster {
 public:
  static constexpr uint32_t kRun = ClusterScorer::kRun;

  VectorCluster(const PostingMeta& meta, const duckdb::InputFile* doc_in,
                std::unique_ptr<QuantizerReader>&& quantizer,
                VectorBlockReader&& payload, uint32_t lane)
    : _quantizer{std::move(quantizer)},
      _reader{_quantizer.get()},
      _pay{std::move(payload)},
      _total{meta.docs_count} {
    _scorer.Start(_reader->BlockSetting(), lane, _total, {&_reader, 1});
    _pay.ReadAheadUntil(_scorer.Records());
    _list.Prepare(meta, doc_in, IndexFeatures::None, false);
  }

  VectorCluster(VectorCluster&&) = delete;
  VectorCluster& operator=(VectorCluster&&) = delete;

  void SetThreshold(score_t threshold) noexcept { _threshold = threshold; }

  void EnableErrors() noexcept {
    _errors = true;
    _scorer.TrackErrors();
  }

  doc_id_t Fill(doc_id_t min, doc_id_t max, uint64_t* IRS_RESTRICT mask,
                score_t* IRS_RESTRICT window, score_t* IRS_RESTRICT errors) {
    SDB_ASSERT(min < max);
    for (;;) {
      for (; _pos != _len; ++_pos) {
        const auto doc = _docs[_pos];
        if (doc >= max) {
          return doc;
        }
        if (doc < min) {
          continue;
        }
        const uint32_t offset = doc - min;
        SetBit(mask[offset / detail::kWindowBits],
               offset % detail::kWindowBits);
        window[offset] = _dist[_pos];
        if (_errors) {
          errors[offset] = _err[_pos];
        }
      }
      if (!Refill()) {
        return doc_limits::kEOF;
      }
    }
  }

  bool NextRun() {
    if (!Refill()) {
      return false;
    }
    _pos = _len;
    return true;
  }

 private:
  bool Refill() {
    for (;;) {
      const auto doc = _base == 0 ? _list.Next() : _list.NextLeaf();
      _pos = 0;
      _len = 0;
      if (doc_limits::eof(doc)) {
        return false;
      }
      const auto leaf = _list.Leaf();
      const auto len = static_cast<uint32_t>(leaf.size());
      absl::c_copy(leaf, _docs.begin());
      _scorer.Score(_pay, _base, len, {&_threshold, 1}, _dist.data(),
                    _err.data());
      _base += len;
      if constexpr (Gate::kAll) {
        _len = len;
      } else {
        _len = Keep(len);
      }
      if (_len != 0) {
        return true;
      }
    }
  }

  uint32_t Keep(uint32_t len) noexcept {
    uint32_t kept = 0;
    for (uint32_t i = 0; i != len; ++i) {
      const auto distance = _dist[i];
      _docs[kept] = _docs[i];
      _dist[kept] = distance;
      if (_errors) {
        _err[kept] = _err[i];
      }
      kept += static_cast<uint32_t>(Gate::Inside(distance, _threshold));
    }
    return kept;
  }

  std::unique_ptr<QuantizerReader> _quantizer;
  QuantizerReader* _reader;
  ClusterScorer _scorer;
  VectorBlockReader _pay;
  detail::PostingLead<InputType> _list;
  std::array<doc_id_t, kRun> _docs;
  std::array<score_t, kRun> _dist;
  std::array<score_t, kRun> _err;
  score_t _threshold = std::numeric_limits<score_t>::lowest();
  bool _errors = false;
  uint32_t _total;
  uint32_t _base = 0;
  uint32_t _len = 0;
  uint32_t _pos = 0;
};

template<typename Cluster>
class VectorClusters {
 public:
  template<typename Args>
  VectorClusters(size_t count, Args&& args)
    : _clusters{count, std::piecewise_construct, std::forward<Args>(args)},
      _order{count, [](uint32_t& slot,
                       size_t i) noexcept { slot = static_cast<uint32_t>(i); }},
      _live{count} {}

  VectorClusters(VectorClusters&&) = delete;
  VectorClusters& operator=(VectorClusters&&) = delete;

  doc_id_t Next(doc_id_t doc) {
    if (doc_limits::eof(doc)) [[unlikely]] {
      return doc;
    }
    const auto target = doc + 1;
    return target <= _doc ? _doc : From(target);
  }

  doc_id_t Seek(doc_id_t target) {
    return target <= _doc ? _doc : From(target);
  }

  score_t Distance() const noexcept { return _window[Offset()]; }

  score_t Error() const noexcept { return _errors[Offset()]; }

  void SetThreshold(score_t threshold) noexcept {
    for (auto& cluster : _clusters) {
      cluster.SetThreshold(threshold);
    }
  }

  void EnableErrors() {
    for (auto& cluster : _clusters) {
      cluster.EnableErrors();
    }
  }

  size_t size() const noexcept { return _clusters.size(); }

  Cluster& operator[](size_t i) noexcept { return _clusters[i]; }

 private:
  uint32_t Offset() const noexcept { return _doc - _min; }

  doc_id_t From(doc_id_t target) {
    if (doc_limits::eof(target)) {
      return _doc = doc_limits::kEOF;
    }
    for (;;) {
      if (!_filled || target >= _min + detail::kWindowDocs) {
        if (_live == 0) {
          return _doc = doc_limits::kEOF;
        }
        Refill(target);
      }
      if (const auto found = detail::FindSet(_mask.data(), target - _min);
          found != detail::kWindowDocs) {
        return _doc = _min + found;
      }
      if (_live == 0 || !detail::NextWindow(_min, _next, target)) {
        return _doc = doc_limits::kEOF;
      }
    }
  }

  void Refill(doc_id_t target) {
    detail::ClearScored(_mask.data(), _window);
    _min = target;
    _filled = true;
    _next = doc_limits::kEOF;
    size_t live = 0;
    for (size_t i = 0; i != _live; ++i) {
      const auto slot = _order[i];
      const auto next = _clusters[slot].Fill(_min, _min + detail::kWindowDocs,
                                             _mask.data(), _window, _errors);
      if (doc_limits::eof(next)) {
        continue;
      }
      _order[live++] = slot;
      _next = std::min(_next, next);
    }
    _live = live;
  }

  detail::Scratch _mask{};
  ABSL_CACHELINE_ALIGNED score_t _window[detail::kWindowDocs]{};
  ABSL_CACHELINE_ALIGNED score_t _errors[detail::kWindowDocs]{};
  containers::Fixed<Cluster> _clusters;
  containers::Fixed<uint32_t> _order;
  size_t _live;
  doc_id_t _min = 0;
  doc_id_t _next = doc_limits::kEOF;
  doc_id_t _doc = doc_limits::kInvalid;
  bool _filled = false;
};

template<typename Cluster, typename Gate, bool HasInner, bool Rescore>
class VectorSlots {
 public:
  template<typename Args>
  VectorSlots(size_t count, Args&& args, score_t edge, probe::Node::ptr&& inner,
              const RawRecipe& raw)
    : _clusters{count, std::forward<Args>(args)},
      _inner{std::move(inner)},
      _raw{raw},
      _edge{edge} {
    _clusters.SetThreshold(edge);
    if (!Rescore && raw.rescore_width > 0.f) {
      _clusters.EnableErrors();
      _width = raw.rescore_width;
    }
  }

  VectorSlots(VectorSlots&&) = delete;
  VectorSlots& operator=(VectorSlots&&) = delete;

  doc_id_t Next(doc_id_t doc) { return _clusters.Next(doc); }

  doc_id_t Seek(doc_id_t target) { return _clusters.Seek(target); }

  doc_id_t Probe(doc_id_t target) { return _clusters.Seek(target); }

  bool Match(doc_id_t doc) {
    const auto distance = _clusters.Distance();
    if constexpr (HasInner) {
      if (_inner.Probe(doc) != doc) {
        return false;
      }
    }
    if constexpr (Rescore) {
      _raw.ComputeDistances({&doc, 1}, {&_distance, 1});
      if constexpr (!Gate::kAll) {
        return Gate::Inside(_distance, _edge);
      }
    } else {
      _distance = distance;
      if (_width > 0.f) {
        _spread = _width * _clusters.Error();
      }
    }
    return true;
  }

  score_t Scale() const noexcept { return _distance; }

  score_t Spread() const noexcept { return _spread; }

 private:
  VectorClusters<Cluster> _clusters;
  [[no_unique_address]] utils::Need<HasInner, probe::Erased> _inner;
  [[no_unique_address]] utils::Need<Rescore, RawVectorReader> _raw;
  score_t _distance = 0.f;
  score_t _spread = 0.f;
  float _width = 0.f;
  score_t _edge;
};

}  // namespace irs::detail
