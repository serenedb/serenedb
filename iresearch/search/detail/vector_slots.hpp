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
#include <core_functions/array_kernels.hpp>
#include <duckdb/storage/external_file_cache/input_file_reader.hpp>
#include <limits>
#include <memory>
#include <span>
#include <tuple>
#include <utility>
#include <vector>

#include "iresearch/analysis/token_attributes.hpp"
#include "iresearch/formats/ann_entries.hpp"
#include "iresearch/formats/column/segment_columns.hpp"
#include "iresearch/formats/ivf/ivf_reader.hpp"
#include "iresearch/formats/ivf/quantizer.hpp"
#include "iresearch/formats/posting/doc_input.hpp"
#include "iresearch/formats/posting_meta.hpp"
#include "iresearch/formats/term_reader.hpp"
#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/detail/column_collector.hpp"
#include "iresearch/search/detail/resolve.hpp"
#include "iresearch/search/detail/scored_context.hpp"
#include "iresearch/search/detail/window.hpp"
#include "iresearch/search/lead/posting_docs.hpp"
#include "iresearch/search/probe/impl.hpp"
#include "iresearch/search/queries/vector_similarity_query.hpp"
#include "iresearch/search/scorers/score_args.hpp"
#include "iresearch/search/scorers/score_function.hpp"
#include "iresearch/search/scorers/scorer.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/attribute_provider.hpp"
#include "iresearch/utils/bit_utils.hpp"
#include "iresearch/utils/containers/fixed.hpp"
#include "iresearch/utils/empty.hpp"
#include "iresearch/utils/memory.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs::detail {

class VectorBlockReader {
 public:
  VectorBlockReader(const duckdb::InputFile& file,
                    const PayloadBlockSetting& setting) noexcept
    : _in{file}, _setting{setting} {
    SDB_ASSERT(std::has_single_bit(_setting.alignment));
    SDB_ASSERT(_setting.alignment <= __STDCPP_DEFAULT_NEW_ALIGNMENT__);
  }

  void Reset(uint64_t base_offset) noexcept { _base = base_offset; }

  void ReadAheadUntil(uint64_t records) {
    _in.ReadAheadUntil(_base + records * _setting.record_size);
  }

  std::span<const byte_type> Read(size_t index, size_t count, size_t group) {
    const uint64_t offset =
      _base + static_cast<uint64_t>(index) * _setting.record_size;
    size_t bytes = count * size_t{_setting.record_size};
    _in.Seek(offset);
    const auto* view = _in.Peek(bytes);
    if (!view) {
      bytes = std::min(count, group) * size_t{_setting.record_size};
      view = _in.Peek(bytes);
      if (view) {
        bytes = _in.Available() / bytes * bytes;
      } else {
        _pin = _in.Pin(offset, bytes);
        view = _pin.Ptr();
      }
    }
    SDB_ASSERT(reinterpret_cast<uintptr_t>(view) % _setting.alignment == 0);
    return {view, bytes};
  }

  uint32_t Records(std::span<const byte_type> block) const noexcept {
    return static_cast<uint32_t>(block.size() / _setting.record_size);
  }

  void HintFine(size_t first, std::span<const uint8_t> marks) const noexcept {
    const auto file = _in.File();
    if (!file) {
      return;
    }
    const size_t gs = _setting.group_size;
    SDB_ASSERT(first % gs == 0);
    SDB_ASSERT(marks.size() % gs == 0);
    const uint64_t record = _setting.fine_record_size;
    SDB_ASSERT(record != 0);
    for (size_t g = 0; g < marks.size(); g += gs) {
      const uint64_t fine = _base +
                            (first + g) * uint64_t{_setting.record_size} +
                            _setting.CoarseBytes();
      const auto group = marks.subspan(g, gs);
      for (size_t i = 0; i < gs;) {
        if (group[i] == 0) {
          ++i;
          continue;
        }
        const size_t from = i;
        while (i < gs && group[i] != 0) {
          ++i;
        }
        file->Hint(fine + from * record, (i - from) * record);
      }
    }
  }

 private:
  duckdb::InputFileReader _in;
  duckdb::FilePin _pin;
  uint64_t _base = 0;
  PayloadBlockSetting _setting;
};

class ClusterExtents {
 public:
  explicit ClusterExtents(const PayloadBlockSetting& setting) noexcept
    : _setting{setting} {}

  uint64_t Add(const PostingMeta& meta) {
    if (const auto extent = DocExtent(meta); extent != 0) {
      _docs.push_back({.offset = meta.doc_start, .size = extent});
    }
    const uint64_t records =
      _setting.RecordCount(size_t{meta.pos_offset} + meta.docs_count);
    const uint64_t end = meta.pay_start + records * _setting.record_size;
    if (_setting.fine_bytes == 0) {
      _pays.push_back({.offset = meta.pay_start, .size = end - meta.pay_start});
      return end - meta.pay_start;
    }
    const uint64_t group = _setting.GroupBytes();
    for (uint64_t at = meta.pay_start; at < end; at += group) {
      _pays.push_back({.offset = at, .size = _setting.CoarseBytes()});
    }
    return records / _setting.group_size * _setting.CoarseBytes();
  }

  void Hint(const duckdb::InputFile& doc_in, const duckdb::InputFile& payload) {
    Hint(doc_in, _docs);
    Hint(payload, _pays);
  }

 private:
  static void Hint(const duckdb::InputFile& in, FileRanges& extents) {
    absl::c_sort(extents,
                 [](const duckdb::FileRange& l, const duckdb::FileRange& r) {
                   return l.offset < r.offset;
                 });
    in.Hint(extents);
    extents.clear();
  }

  PayloadBlockSetting _setting;
  FileRanges _docs;
  FileRanges _pays;
};

inline bool MayHaveNullRows(const ColumnReader& column) {
  return (column.HasValidity() || column.InMemory()) &&
         column.MergedStatistics().CanHaveNull();
}

struct RawRecipe {
  const ColumnReader* column = nullptr;
  const SegmentColumns* reader = nullptr;
  std::span<const float> query;
  uint32_t d = 0;
  VectorMetric metric = VectorMetric::L2Sqr;
  float rescore_width = 0.f;
};

class RawVectorReader {
 public:
  RawVectorReader(const ColumnReader& vector_column,
                  const SegmentColumns& col_reader, uint32_t d)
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
    const auto row = static_cast<uint32_t>(doc - doc_limits::min());
    auto entry = _entries->First(row);
    const auto end = _entries->End(row);
    if (entry == end) {
      return std::numeric_limits<score_t>::quiet_NaN();
    }
    _best.assign(queries.size() / _d, std::numeric_limits<float>::lowest());
    while (entry < end) {
      size_t got = 0;
      const auto* run = ReadSome(entry + doc_limits::min(), end - entry, got);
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
        const size_t stride = static_cast<size_t>(_d) * sizeof(float);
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
  const byte_type* PrefetchRow(doc_id_t doc) noexcept {
    if (_in_memory) {
      return nullptr;
    }
    if (_entries) {
      const auto row = static_cast<uint32_t>(doc - doc_limits::min());
      const auto first = _entries->First(row);
      HintRun(first + doc_limits::min(), _entries->End(row) - first);
      return nullptr;
    }
    const auto* child = _column->Child();
    const uint64_t elem = (static_cast<uint64_t>(doc) - doc_limits::min()) * _d;
    const auto w = child->Locate(elem, _win);
    const auto& blocks = child->DataBlocks();
    if (w.block >= blocks.size()) {
      return nullptr;
    }
    const auto& m = blocks[w.block];
    const uint64_t span = static_cast<uint64_t>(_d) * sizeof(float);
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
    const uint64_t span = static_cast<uint64_t>(_d) * sizeof(float);
    for (uint64_t o = 0; o < span; o += 64) {
      __builtin_prefetch(reinterpret_cast<const char*>(row) + o, 0, 3);
    }
  }

 private:
  void HintRun(doc_id_t first, size_t count) noexcept {
    const auto* file = _read_ctx.File();
    if (_in_memory || !file) {
      return;
    }
    const auto* child = _column->Child();
    const uint64_t elem =
      (static_cast<uint64_t>(first) - doc_limits::min()) * _d;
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
    const uint64_t end =
      std::min<uint64_t>(elem + static_cast<uint64_t>(count) * _d, w.end);
    file->Hint(m.file_offset + (elem - w.begin) * sizeof(float),
               (end - elem) * sizeof(float));
  }

  const byte_type* ReadSome(doc_id_t first, size_t count, size_t& got) {
    if (_in_memory) {
      got = count;
      return reinterpret_cast<const byte_type*>(
        _vreader.ReadDocBatch(first, count));
    }
    const auto* child = _column->Child();
    SDB_ASSERT(child);
    const uint64_t elem =
      (static_cast<uint64_t>(first) - doc_limits::min()) * _d;
    _win = child->Locate(elem, _win);
    const auto window = _win;
    const auto& blocks = child->DataBlocks();
    const auto& meta = blocks[window.block];
    SDB_ASSERT(elem >= window.begin && elem < window.end);
    if (meta.codec->type == duckdb::CompressionType::COMPRESSION_UNCOMPRESSED) {
      const uint64_t want = elem + static_cast<uint64_t>(count) * _d;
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
      const auto fit = static_cast<size_t>((end - elem) / _d);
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
  std::vector<float> _best;
  const AnnEntries* _entries = nullptr;
  uint32_t _d;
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

struct ClusterLayout {
  PayloadBlockSetting setting;
  uint32_t lane = 0;
  uint32_t end = 0;
  uint32_t records = 0;

  ClusterLayout(const PayloadBlockSetting& block, uint32_t first,
                uint32_t docs) noexcept
    : setting{block},
      lane{first},
      end{first + docs},
      records{static_cast<uint32_t>(block.RecordCount(first + docs))} {
    SDB_ASSERT(setting.group_size != 0);
    SDB_ASSERT(lane < setting.group_size);
  }

  uint32_t GroupRecords(uint32_t first) const noexcept {
    return std::min(first + setting.group_size, records) - first;
  }
};

class ClusterScorer {
 public:
  explicit ClusterScorer(QuantizerReader& reader) noexcept : _reader{&reader} {}

  void Start(const ClusterLayout& layout) {
    _layout = &layout;
    _cache.resize(2 * size_t{layout.setting.group_size});
    _cached_first = 0;
    _cached_end = 0;
  }

  void SetLimit(score_t threshold) noexcept { _threshold = threshold; }

  void TrackErrors() noexcept { _errors = true; }

  void Score(VectorBlockReader& pay, uint32_t base, uint32_t len, score_t* out,
             score_t* err) {
    SDB_ASSERT(_layout);
    const auto& layout = *_layout;
    SDB_ASSERT(layout.lane + base + len <= layout.end);
    uint32_t lane = layout.lane + base;
    const uint32_t gs = layout.setting.group_size;
    if (lane % gs != 0) {
      const uint32_t take = ServeGroup(pay, lane, len, out, err);
      lane += take;
      out += take;
      err += take;
      len -= take;
    }
    for (uint32_t full = len / gs * gs; full != 0;) {
      const auto block = pay.Read(lane, full, gs);
      const uint32_t records = pay.Records(block);
      ScoreBlock(pay, block, lane, records, out, err);
      lane += records;
      out += records;
      err += records;
      len -= records;
      full -= records;
    }
    if (len == 0) {
      return;
    }
    if (const uint32_t records = layout.GroupRecords(lane); records == len) {
      ScoreBlock(pay, pay.Read(lane, records, gs), lane, records, out, err);
      return;
    }
    ServeGroup(pay, lane, len, out, err);
  }

 private:
  void ScoreBlock(VectorBlockReader& pay, std::span<const byte_type> block,
                  uint32_t first, uint32_t records, score_t* out,
                  score_t* err) {
    _marks.resize(records);
    if (_reader->ComputeCoarse(block, _threshold, out, _marks.data())) {
      pay.HintFine(first, _marks);
      _reader->ComputeFine(block, _marks.data(), out);
    }
    if (_errors) {
      _reader->BlockErrors(block, {out, records}, err);
    }
  }

  uint32_t ServeGroup(VectorBlockReader& pay, uint32_t lane, uint32_t len,
                      score_t* out, score_t* err) {
    const auto& layout = *_layout;
    const uint32_t gs = layout.setting.group_size;
    if (lane < _cached_first || lane >= _cached_end) {
      const uint32_t first = lane / gs * gs;
      const uint32_t records = layout.GroupRecords(first);
      ScoreBlock(pay, pay.Read(first, records, gs), first, records,
                 _cache.data(), _cache.data() + gs);
      _cached_first = first;
      _cached_end = first + std::min<uint32_t>(records, layout.end - first);
    }
    const uint32_t take = std::min(len, _cached_end - lane);
    const uint32_t from = lane - _cached_first;
    std::copy_n(_cache.begin() + from, take, out);
    if (_errors) {
      std::copy_n(_cache.begin() + gs + from, take, err);
    }
    return take;
  }

  QuantizerReader* _reader;
  const ClusterLayout* _layout = nullptr;
  std::vector<score_t> _cache;
  std::vector<uint8_t> _marks;
  score_t _threshold = std::numeric_limits<score_t>::lowest();
  uint32_t _cached_first = 0;
  uint32_t _cached_end = 0;
  bool _errors = false;
};

template<typename InputType, typename Gate>
class VectorCluster {
 public:
  static constexpr uint32_t kRun = doc_limits::kBlockSize;

  VectorCluster(const PostingMeta& meta, const duckdb::InputFile* doc_in,
                std::unique_ptr<QuantizerReader>&& quantizer,
                VectorBlockReader&& payload, uint32_t lane)
    : _quantizer{std::move(quantizer)},
      _scorer{*_quantizer},
      _pay{std::move(payload)},
      _layout{_quantizer->BlockSetting(), lane, meta.docs_count},
      _total{meta.docs_count} {
    _scorer.Start(_layout);
    _pay.ReadAheadUntil(_layout.records);
    _list.Prepare(meta, doc_in, IndexFeatures::None, false);
  }

  VectorCluster(VectorCluster&&) = delete;
  VectorCluster& operator=(VectorCluster&&) = delete;

  void SetThreshold(score_t threshold) noexcept {
    _threshold = threshold;
    _scorer.SetLimit(threshold);
  }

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
        const auto offset = doc - min;
        SetBit(mask[offset / detail::kWindowBits],
               offset % detail::kWindowBits);
        window[offset] = _dist[_pos];
        if (_errors) {
          errors[offset] = _err[_pos];
        }
      }
      if (!Refill()) {
        return doc_limits::eof();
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

  std::span<const doc_id_t> RunDocs() const noexcept {
    return {_docs.data(), _len};
  }

  std::span<const score_t> RunScores() const noexcept {
    return {_dist.data(), _len};
  }

  std::span<const score_t> RunErrors() const noexcept {
    return {_err.data(), _len};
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
      _scorer.Score(_pay, _base, len, _dist.data(), _err.data());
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
  ClusterScorer _scorer;
  VectorBlockReader _pay;
  ClusterLayout _layout;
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
    const auto target = doc + 1;
    return target <= _doc ? _doc : From(target);
  }

  doc_id_t Seek(doc_id_t target) {
    return target <= _doc ? _doc : From(target);
  }

  score_t Distance() const noexcept { return _window[_doc - _min]; }

  score_t Error() const noexcept { return _errors[_doc - _min]; }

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
  doc_id_t From(doc_id_t target) {
    if (doc_limits::eof(target)) {
      return _doc = doc_limits::eof();
    }
    for (;;) {
      if (!_filled || target >= _min + detail::kWindowDocs) {
        if (_live == 0) {
          return _doc = doc_limits::eof();
        }
        Refill(target);
      }
      if (const auto found = detail::FindSet(_mask.data(), target - _min);
          found != detail::kWindowDocs) {
        return _doc = _min + found;
      }
      if (_live == 0 || !detail::NextWindow(_min, _next, target)) {
        return _doc = doc_limits::eof();
      }
    }
  }

  void Refill(doc_id_t target) {
    detail::ClearScored(_mask.data(), _window);
    _min = target;
    _filled = true;
    _next = doc_limits::eof();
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
  doc_id_t _next = doc_limits::eof();
  doc_id_t _doc = doc_limits::invalid();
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
