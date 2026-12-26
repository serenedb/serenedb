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

#include "iresearch/index/hit_batcher.hpp"

#include <bit>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector/list_vector.hpp>
#include <iresearch/planner/filter/expression_filter.hpp>
#include <iresearch/planner/filter/table_filter_functions.hpp>
#include <limits>

#include "iresearch/formats/column/internal/gather_arms.hpp"
#include "iresearch/index/segment_reader.hpp"
#include "iresearch/utils/assert.hpp"

namespace irs {
namespace {

bool IsListLike(const duckdb::LogicalType& type) noexcept {
  return type.id() == duckdb::LogicalTypeId::LIST ||
         type.id() == duckdb::LogicalTypeId::MAP;
}

constexpr duckdb::idx_t kMinDenseBatch = 64;
constexpr duckdb::idx_t kMinFilteredBatch = 32;
constexpr uint64_t kBatchGrowth = 8;

}  // namespace

HitBatcher::HitBatcher(std::span<const ColumnstoreProjection> projections,
                       irs::field_id pk_field_id, bool track_scores,
                       bool prefetch)
  : _projections{projections},
    _pk_field_id{pk_field_id},
    _track_scores{track_scores},
    _prefetch{prefetch},
    _docs(kStaged + irs::doc_limits::kDocsSlack) {
  _sel_data = std::make_shared<duckdb::SelectionData>(STANDARD_VECTOR_SIZE);
}

HitBatcher::~HitBatcher() = default;

void HitBatcher::BeginSegment(uint32_t seg_idx, const irs::SegmentView& segment,
                              duckdb::ClientContext* context,
                              ColFilterStateCache* states,
                              std::span<const ColFilterSpec> filters) {
  SDB_ASSERT(Empty(), "drain the batcher before switching segments");
  SDB_ASSERT(filters.empty() || states != nullptr,
             "bound filters need the worker's state cache");
  _seg_idx = seg_idx;
  _bound = true;
  _len = 0;
  _group = 0;
  _batch = 0;
  _compact = false;
  _compact_dense = false;
  _columns.clear();
  _absent.clear();
  _filters.Clear();
  _score_filter = nullptr;
  _score_state = nullptr;
  _rg_col = nullptr;
  _rg_cache_begin = 1;
  _rg_cache_end = 0;
  _prefetched_begin = 1;
  _prefetched_end = 0;
  _col_reader = &segment.Base().Reader();
  if (_ctx) {
    _ctx->Reset(*_col_reader);
  } else {
    _ctx = std::make_unique<irs::ReadContext>(*_col_reader);
  }

  // This segment's active pushed filters. The score filter needs no columnstore
  // reader; each `.col` filter binds its column.
  for (const auto& spec : filters) {
    if (spec.is_score && _track_scores) {
      _score_filter = spec.filter;
      _score_state = &states->State(*context, *spec.filter);
    }
  }
  if (!filters.empty()) {
    _filters.Bind(segment, *_ctx, filters, *context, *states);
  }
  _rg_col = _filters.WindowColumn();

  const auto bind = [&](Column& c, const irs::ColumnReader& r) {
    c.reader = &r;
    c.out_type = r.Type();
    c.list_like = IsListLike(r.Type());
    c.state = std::make_unique<irs::ColumnReader::ScanState>(r.InitScan(*_ctx));
    if (!_rg_col) {
      _rg_col = &r;
    }
  };

  if (_pk_field_id != irs::field_limits::invalid()) {
    const auto* pk = segment.Column(_pk_field_id);
    SDB_ASSERT(pk != nullptr);
    auto& c = _columns.emplace_back();
    c.is_pk = true;
    bind(c, *pk);
    if (!_pk_out) {
      _pk_out = std::make_unique<irs::ColumnReader::VectorScratch>(pk->Type());
    }
  }
  std::vector<duckdb::LogicalType> filtered;
  for (const auto& p : _projections) {
    const auto* r = segment.Column(static_cast<irs::field_id>(p.column_id));
    if (r == nullptr) {
      _absent.push_back(p.output_slot);
      continue;
    }
    auto& c = _columns.emplace_back();
    c.slot = p.output_slot;
    if (!p.IsExtract() &&
        _filters.AttachOutputSlot(static_cast<irs::field_id>(p.column_id),
                                  p.output_slot)) {
      c.out_type = r->Type();
      c.list_like = IsListLike(r->Type());
      if (filtered.size() <= p.output_slot) {
        filtered.resize(p.output_slot + 1, duckdb::LogicalType::SQLNULL);
      }
      filtered[p.output_slot] = r->Type();
      if (!_rg_col) {
        _rg_col = r;
      }
      continue;
    }
    c.extract = p.IsExtract();
    if (c.extract) {
      c.reader = r;
      c.out_type = p.extract_scan_type;
      c.list_like = IsListLike(c.out_type);
      c.extract_binding = std::make_unique<ExtractBinding>();
      c.extract_binding->Bind(*r, *_ctx, p.extract_path, p.extract_scan_type,
                              context);
      if (!_rg_col) {
        _rg_col = r;
      }
    } else {
      bind(c, *r);
    }
  }

  _filters.FinishBind();
  if (_filtered.GetTypes() != filtered) {
    _filtered.Destroy();
    std::vector<bool> used(filtered.size());
    absl::c_transform(filtered, used.begin(), [](const auto& type) {
      return type.id() != duckdb::LogicalTypeId::SQLNULL;
    });
    _filtered.Initialize(*context, filtered, used);
  }
  for (auto& c : _columns) {
    if (!c.reader) {
      c.values = &_filtered.data[c.slot];
    }
  }
}

void HitBatcher::CollectBlocks(const irs::SegmentReader& columns,
                               uint64_t first, uint64_t last,
                               std::vector<duckdb::FileRange>& out) const {
  const auto collect = [&](irs::field_id id) {
    if (const auto* column = columns.Column(id)) {
      column->CollectBlocks(first, last, out);
    }
  };
  if (_pk_field_id != irs::field_limits::invalid()) {
    collect(_pk_field_id);
  }
  for (const auto& p : _projections) {
    collect(p.column_id);
  }
}

uint64_t HitBatcher::RgEndFor(uint64_t row) noexcept {
  if (row < _rg_cache_begin || row >= _rg_cache_end) {
    _rg_cache_end = _rg_col != nullptr ? _rg_col->RowGroupEnd(row)
                                       : std::numeric_limits<uint64_t>::max();
    _rg_cache_begin = row;
  }
  return std::min(_rg_cache_end, row + STANDARD_VECTOR_SIZE);
}

bool HitBatcher::DrainCompact() {
  if (_compact) {
    Compact();
  }
  return Ready();
}

void HitBatcher::BuildSel(duckdb::idx_t first, duckdb::idx_t n) {
  _anchor = Row(first);
  _span = static_cast<duckdb::idx_t>(Row(first + n - 1) - _anchor + 1);
  _sel.Initialize(_sel_data);
  for (duckdb::idx_t i = 0; i < n; ++i) {
    _sel.set_index(i, Row(first + i) - _anchor);
  }
}

void HitBatcher::FillAbsent(duckdb::DataChunk& output) const {
  for (const auto slot : _absent) {
    auto& out = output.data[slot];
    out.SetVectorType(duckdb::VectorType::CONSTANT_VECTOR);
    duckdb::ConstantVector::SetNull(out, true);
  }
}

void HitBatcher::FinishBatch(Batch& batch, duckdb::idx_t count) {
  batch.count = count;
  batch.docs = {_docs.data(), count};
  if (_track_scores) {
    batch.scores = {ScoreData(), count};
    batch.score_vec = ScoreVector();
  }
  _ready = Pending::None;
  _compact = true;
  _next_batch = _checked + _checked / kBatchGrowth;
}

duckdb::idx_t HitBatcher::OpenWindow(uint64_t row) {
  SDB_ASSERT(!Ready(), "emit the pending batch before pushing more");
  if (DrainCompact()) {
    return 0;
  }
  if (_len != _group && row >= _group_rg_end) {
    CloseGroup();
    if (Ready()) {
      return 0;
    }
  }
  if (_len == _group) {
    _group_rg_end = RgEndFor(row);
  }
  return _group_rg_end - row;
}

void HitBatcher::Finalize() {
  SDB_ASSERT(!Ready(), "emit the pending batch before Finalize");
  if (DrainCompact()) {
    return;
  }
  CloseGroup();
  if (_ready == Pending::None && _len != 0) {
    _ready = Pending::Scratch;
    _group = _len;
    _batch = _len;
    _compact = true;
  }
}

float* HitBatcher::ScoreData() {
  auto& s = _score_bufs[_score_idx];
  if (!s) {
    s = std::make_unique<irs::ColumnReader::VectorScratch>(
      duckdb::LogicalType::FLOAT, kStaged + irs::doc_limits::kScoresSlack);
  }
  return duckdb::FlatVector::GetDataMutable<float>(s->vector);
}

void HitBatcher::Compact() {
  SDB_ASSERT(_compact && !Ready());
  const auto tail = _len - _batch;
  if (tail != 0 && _batch != 0) {
    std::copy_n(_docs.begin() + _batch, tail, _docs.begin());
  }
  if (_track_scores && _score_bufs[_score_idx]) {
    // The emitted batch's chunk still References the current buffer: flip to
    // the other one and carry the leftover tail across.
    const float* old_scores = ScoreData();
    _score_idx ^= 1;
    auto& s = _score_bufs[_score_idx];
    if (s) {
      s->Reset();
    }
    if (tail != 0) {
      std::copy_n(old_scores + _batch, tail, ScoreData());
    }
  }
  _len = tail;
  _group = 0;
  _batch = 0;
  _compact = false;
  if (_compact_dense) {
    _compact_dense = false;
    _ready = Pending::Dense;
    _batch = _len;
  }
}

bool HitBatcher::FilterGroup(duckdb::DataChunk& values) {
  auto hits = _len - _group;
  auto* docs = &_docs[_group];
  auto* scores = _track_scores ? ScoreData() + _group : nullptr;
  _checked += hits;
  if (_score_filter) {
    hits = ColFilterChain::FilterDocsScores(*_score_filter, *_score_state, docs,
                                            scores, hits);
  }
  if (hits != 0 && !_filters.Empty()) {
    BuildSel(_group, hits);
    const auto kept =
      _filters.FilterWindow(_anchor, _span, _sel, hits, &values);
    if (kept != 0) {
      ColFilterChain::CompactByOffsets(_sel, hits, kept, _anchor, docs, scores,
                                       docs, scores);
      _filters.FinishOutputs(_anchor, _span, _sel, kept, values);
    }
    hits = kept;
  }
  _len = _group + hits;
  _keeps_rows = hits >= kMinFilteredBatch;
  return hits != 0;
}

void HitBatcher::CloseGroup() {
  if (_len == _group) {
    return;
  }
  if (HasFilters()) {
    if (_group == 0 && _keeps_rows) {
      _ready = Pending::Unfiltered;
      return;
    }
    _filtered.Reset();
    if (!FilterGroup(_filtered)) {
      return;
    }
  }
  if (_len - _group >= (HasFilters() ? kMinFilteredBatch : kMinDenseBatch)) {
    if (_group == 0) {
      _ready = Pending::Dense;
      _batch = _len;
    } else {
      _ready = Pending::Scratch;
      _batch = _group;
      _compact = true;
      _compact_dense = true;
    }
    return;
  }
  ScatterGroup();
  _group = _len;
  if (_len > STANDARD_VECTOR_SIZE - kMinDenseBatch ||
      (HasFilters() && _checked >= _next_batch)) {
    _ready = Pending::Scratch;
    _batch = _len;
    _compact = true;
  }
}

void HitBatcher::PrefetchColumns(uint64_t anchor, duckdb::idx_t span) {
  if (!_prefetch ||
      (anchor >= _prefetched_begin && anchor + span <= _prefetched_end)) {
    return;
  }
  const auto* file = _ctx ? _ctx->File() : nullptr;
  if (!file) {
    return;
  }
  _extents.clear();
  auto end = std::numeric_limits<uint64_t>::max();
  for (const auto& c : _columns) {
    if (c.reader) {
      end = std::min(
        end, c.reader->CollectBlocks(anchor, anchor + span - 1, _extents));
    }
  }
  file->Prefetch(_extents);
  _prefetched_begin = anchor;
  _prefetched_end = end;
}

void HitBatcher::ScatterGroup() {
  const auto hits = _len - _group;
  if (_filters.Empty()) {
    BuildSel(_group, hits);
  }
  PrefetchColumns(_anchor, _span);
  for (auto& c : _columns) {
    auto& out = c.is_pk ? PkOut() : Scratch(c);
    if (c.values) {
      if (_group == 0 && c.list_like) {
        duckdb::ListVector::SetListSize(out, 0);
      }
      duckdb::VectorOperations::Copy(*c.values, out, hits, 0, _group);
    } else {
      MaterializeColumn(c, hits, _group, out, _group, /*dense=*/false);
    }
  }
}

duckdb::Vector& HitBatcher::Scratch(Column& c) {
  if (_group == 0) {
    c.scratch_idx ^= 1;
    auto& s = c.scratch[c.scratch_idx];
    if (!s) {
      s = std::make_unique<irs::ColumnReader::VectorScratch>(c.out_type);
      return s->vector;
    }
    return s->Reset();
  }
  return c.scratch[c.scratch_idx]->vector;
}

duckdb::Vector& HitBatcher::PkOut() {
  return _group == 0 ? _pk_out->Reset() : _pk_out->vector;
}

void HitBatcher::MaterializeColumn(Column& c, duckdb::idx_t hits,
                                   duckdb::idx_t first, duckdb::Vector& out,
                                   duckdb::idx_t at, bool dense) {
  if (at == 0 && c.list_like) {
    duckdb::ListVector::SetListSize(out, 0);
  }
  if (c.extract) {
    const DocRows rows{std::span<const irs::doc_id_t>{&_docs[first], hits}};
    c.extract_binding->MaterializeRows(rows, out, at, dense);
    return;
  }
  SDB_ASSERT(!dense || (at == 0 && _span <= STANDARD_VECTOR_SIZE));
  if (!dense &&
      column_internal::FetchSparse(
        c.point, *_col_reader, *c.reader,
        std::span<const irs::doc_id_t>{&_docs[first], hits}, _span, out, at)) {
    return;
  }
  column_internal::GatherSelected(*c.reader, *c.state, _anchor, _sel, hits,
                                  _span, out, at, dense);
}

HitBatcher::Batch HitBatcher::Emit(duckdb::DataChunk& output) {
  SDB_ASSERT(Ready());
  Batch batch;
  batch.seg = _seg_idx;
  const bool filter = _ready == Pending::Unfiltered;
  if (filter) {
    FilterGroup(output);
    _batch = _len;
  }
  if (_ready != Pending::Scratch) {
    if (_batch != 0) {
      if (_filters.Empty()) {
        BuildSel(0, _batch);
      }
      PrefetchColumns(_anchor, _span);
    }
    for (auto& c : _columns) {
      if (c.values) {
        if (!filter) {
          output.data[c.slot].Reference(*c.values);
        }
        continue;
      }
      auto& out = c.is_pk ? _pk_out->Reset() : output.data[c.slot];
      if (_batch != 0) {
        MaterializeColumn(c, _batch, 0, out, 0, /*dense=*/true);
      }
      if (c.is_pk) {
        batch.pk = &out;
      }
    }
  } else {
    for (auto& c : _columns) {
      if (c.is_pk) {
        batch.pk = &_pk_out->vector;
      } else if (c.scratch[c.scratch_idx]) {
        output.data[c.slot].Reference(c.scratch[c.scratch_idx]->vector);
      }
    }
  }
  FillAbsent(output);
  FinishBatch(batch, _batch);
  return batch;
}

}  // namespace irs
