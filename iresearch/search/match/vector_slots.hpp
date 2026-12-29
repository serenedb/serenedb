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

#include <algorithm>
#include <array>
#include <bit>
#include <limits>
#include <memory>
#include <span>
#include <tuple>
#include <utility>
#include <vector>

#include "iresearch/analysis/token_attributes.hpp"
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
#include "iresearch/utils/containers/fixed.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/meta/attribute_provider.hpp"
#include "iresearch/utils/meta/empty.hpp"
#include "iresearch/utils/meta/type_limits.hpp"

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

  void ComputeDistances(std::span<const doc_id_t> docs,
                        std::span<score_t> out) {
    SDB_ASSERT(_dist);
    SDB_ASSERT(out.size() >= docs.size());
    for (size_t i = 0; docs.size() > 1 && i < docs.size();) {
      const size_t run = ConsecutiveRunLength(docs, i);
      HintRun(docs[i], run);
      i += run;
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

  score_t ComputeDistance(doc_id_t doc, const byte_type* row) {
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
  std::vector<byte_type> _buf;
  VectorDistanceFn _dist = nullptr;
  std::vector<float> _query;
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

template<typename InputType, typename Gate>
class VectorCluster {
 public:
  static constexpr uint32_t kRun = doc_limits::kBlockSize;

  // What scoring one cluster keeps between two ranges of its rows: the query
  // prepared for the cluster and the last group of records it scored.
  struct Scorer {
    std::unique_ptr<QuantizerReader> quantizer;
    std::vector<score_t> cache;
    uint32_t cached_first = 0;
    uint32_t cached_end = 0;
  };

  VectorCluster(const PostingMeta& meta, const duckdb::InputFile* doc_in,
                std::unique_ptr<QuantizerReader>&& quantizer,
                VectorBlockReader&& payload, uint32_t lane)
    : _scorer{.quantizer = std::move(quantizer)},
      _pay{std::move(payload)},
      _total{meta.docs_count},
      _lane{lane} {
    SDB_ASSERT(_scorer.quantizer);
    _setting = _scorer.quantizer->BlockSetting();
    SDB_ASSERT(_setting.group_size != 0);
    Open(meta, doc_in);
  }

  VectorCluster(VectorCluster&&) = delete;
  VectorCluster& operator=(VectorCluster&&) = delete;

  // Points the reader at another cluster of the same segment and query. Its
  // scorer has to be the current one by then.
  void Reopen(const PostingMeta& meta, const duckdb::InputFile* doc_in,
              VectorBlockReader&& payload, uint32_t lane) {
    _pay = std::move(payload);
    std::destroy_at(&_list);
    std::construct_at(&_list);
    _docs = {};
    _total = meta.docs_count;
    _lane = lane;
    _leaf = 0;
    _pos = 0;
    _from = 0;
    Open(meta, doc_in);
  }

  Scorer& CurrentScorer() noexcept { return _scorer; }

  PayloadBlockSetting BlockSetting() const noexcept { return _setting; }

  void SetThreshold(score_t threshold) noexcept { _threshold = threshold; }

  void EnableErrors() noexcept { _errors = true; }

  doc_id_t Fill(doc_id_t min, doc_id_t window_end, doc_id_t limit,
                uint64_t* IRS_RESTRICT mask, score_t* IRS_RESTRICT window,
                score_t* IRS_RESTRICT errors) {
    SDB_ASSERT(min < window_end && min < limit);
    for (;;) {
      if (_from == _pos && !NextRun(min, limit)) {
        return _pos == _docs.size() ? doc_limits::kEOF : _docs[_pos];
      }
      for (; _from != _pos; ++_from) {
        const auto doc = _docs[_from];
        if (doc >= window_end) {
          return doc;
        }
        if (doc < min || !Gate::Inside(_dist[_from], _threshold)) {
          continue;
        }
        const uint32_t offset = doc - min;
        SetBit(mask[offset / detail::kWindowBits],
               offset % detail::kWindowBits);
        window[offset] = _dist[_from];
        if (_errors) {
          errors[offset] = _err[_from];
        }
      }
    }
  }

  bool NextRun(doc_id_t min, doc_id_t max) {
    const bool seek = _docs.empty() || min > _docs.back();
    if (seek || _pos == _docs.size()) {
      const auto doc = seek ? _list.Probe(min) : _list.NextLeaf();
      _pos = 0;
      if (doc_limits::eof(doc)) {
        _from = 0;
        _docs = {};
        return false;
      }
      _docs = _list.Leaf();
      _leaf = _list.Ordinal(_total);
    } else if (_docs[_pos] < min) {
      const auto left = _docs.subspan(_pos);
      _pos +=
        static_cast<uint32_t>(absl::c_lower_bound(left, min) - left.begin());
    }
    _from = _pos;
    if (_docs[_pos] >= max) {
      return false;
    }
    const auto run = _docs.subspan(_pos);
    _pos += static_cast<uint32_t>(absl::c_lower_bound(run, max) - run.begin());
    ComputeRange(_leaf + _from, _pos - _from, _dist.data() + _from,
                 _err.data() + _from);
    return true;
  }

  std::span<const doc_id_t> RunDocs() const noexcept {
    return _docs.subspan(_from, _pos - _from);
  }

  std::span<const score_t> RunScores() const noexcept {
    return {_dist.data() + _from, _pos - _from};
  }

  std::span<const score_t> RunErrors() const noexcept {
    return {_err.data() + _from, _pos - _from};
  }

 private:
  void Open(const PostingMeta& meta, const duckdb::InputFile* doc_in) {
    SDB_ASSERT(_scorer.quantizer);
    SDB_ASSERT(_lane < std::max<uint32_t>(1, _setting.group_size));
    _scorer.cache.resize(2 * size_t{_setting.group_size});
    _end = _lane + _total;
    _records = static_cast<uint32_t>(_setting.RecordCount(_end));
    _pay.ReadAheadUntil(_records);
    _list.Prepare(meta, doc_in, IndexFeatures::None, false);
  }

  uint32_t GroupRecords(uint32_t first) const noexcept {
    return std::min(first + _setting.group_size, _records) - first;
  }

  void ScoreBlock(std::span<const byte_type> block, uint32_t records,
                  score_t* out, score_t* err) {
    _scorer.quantizer->ComputeBlock(block, _threshold, out);
    if (_errors) {
      _scorer.quantizer->BlockErrors(block, {out, records}, err);
    }
  }

  uint32_t ServeGroup(uint32_t lane, uint32_t len, score_t* out, score_t* err) {
    if (lane < _scorer.cached_first || lane >= _scorer.cached_end) {
      const uint32_t gs = _setting.group_size;
      const uint32_t first = lane / gs * gs;
      const uint32_t records = GroupRecords(first);
      ScoreBlock(_pay.Read(first, records, gs), records, _scorer.cache.data(),
                 _scorer.cache.data() + gs);
      _scorer.cached_first = first;
      _scorer.cached_end = first + std::min<uint32_t>(records, _end - first);
    }
    const uint32_t take = std::min(len, _scorer.cached_end - lane);
    const uint32_t from = lane - _scorer.cached_first;
    std::copy_n(_scorer.cache.begin() + from, take, out);
    if (_errors) {
      std::copy_n(_scorer.cache.begin() + _setting.group_size + from, take,
                  err);
    }
    return take;
  }

  void ComputeRange(uint32_t base, uint32_t len, score_t* out, score_t* err) {
    SDB_ASSERT(base + len <= _total);
    uint32_t lane = _lane + base;
    const uint32_t gs = _setting.group_size;
    if (lane % gs != 0) {
      const uint32_t take = ServeGroup(lane, len, out, err);
      lane += take;
      out += take;
      err += take;
      len -= take;
    }
    for (uint32_t full = len / gs * gs; full != 0;) {
      const auto block = _pay.Read(lane, full, gs);
      const uint32_t records = _pay.Records(block);
      ScoreBlock(block, records, out, err);
      lane += records;
      out += records;
      err += records;
      len -= records;
      full -= records;
    }
    if (len == 0) {
      return;
    }
    if (const uint32_t records = GroupRecords(lane); records == len) {
      ScoreBlock(_pay.Read(lane, records, gs), records, out, err);
      return;
    }
    ServeGroup(lane, len, out, err);
  }

  Scorer _scorer;
  VectorBlockReader _pay;
  detail::PostingLead<InputType> _list;
  std::span<const doc_id_t> _docs;
  std::array<score_t, kRun> _dist;
  std::array<score_t, kRun> _err;
  PayloadBlockSetting _setting;
  score_t _threshold = std::numeric_limits<score_t>::lowest();
  bool _errors = false;
  uint32_t _total;
  uint32_t _lane;
  uint32_t _end = 0;
  uint32_t _records = 0;
  uint32_t _leaf = 0;
  uint32_t _pos = 0;
  uint32_t _from = 0;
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

  doc_id_t SeekRange(doc_id_t min, doc_id_t max) {
    _limit = max;
    _filled = false;
    return From(min);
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
    for (;;) {
      if (target >= _limit) {
        return _doc = doc_limits::kEOF;
      }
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
      const auto next =
        _clusters[slot].Fill(_min, _min + detail::kWindowDocs, _limit,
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
  doc_id_t _limit = doc_limits::kEOF;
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

  doc_id_t SeekRange(doc_id_t min, doc_id_t max) {
    return _clusters.SeekRange(min, max);
  }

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
