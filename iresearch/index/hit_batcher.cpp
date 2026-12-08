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

#include <algorithm>
#include <bit>
#include <duckdb/common/vector/flat_vector.hpp>
#include <duckdb/common/vector/list_vector.hpp>
#include <duckdb/planner/filter/expression_filter.hpp>
#include <duckdb/planner/filter/table_filter_functions.hpp>
#include <duckdb/storage/external_file_cache/external_file_cache.hpp>
#include <duckdb/storage/table/column_segment.hpp>
#include <limits>

#include "iresearch/formats/column/internal/gather_arms.hpp"
#include "iresearch/formats/column/segment_columns.hpp"
#include "iresearch/utils/assert.hpp"

namespace irs {
namespace {

bool IsListLike(const duckdb::LogicalType& type) noexcept {
  return type.id() == duckdb::LogicalTypeId::LIST ||
         type.id() == duckdb::LogicalTypeId::MAP;
}

constexpr duckdb::idx_t kDenseDensity = 32;
constexpr duckdb::idx_t kMinDenseBatch = 64;
constexpr uint64_t kMinAhead = duckdb::InputFile::MAX_HINT;

}  // namespace

HitBatcher::HitBatcher(std::span<const ColumnstoreProjection> projections,
                       irs::field_id pk_field_id, bool track_scores,
                       uint64_t ahead_bytes)
  : _projections{projections},
    _pk_field_id{pk_field_id},
    _track_scores{track_scores},
    _ahead_bytes{ahead_bytes} {
  _sel_data = duckdb::make_buffer<duckdb::SelectionData>(STANDARD_VECTOR_SIZE);
  _sel.Initialize(_sel_data);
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
  _ahead_rg_begin = 0;
  _ahead_rg_end = 0;
  _ahead_next_end = 0;
  _ahead_refill = 0;
  _ahead_window = 0;
  _col_reader = &segment.Base().Columns();
  if (_ctx) {
    _ctx->Reset(*_col_reader);
  } else {
    _ctx = std::make_unique<irs::ReadContext>(*_col_reader);
  }

  // This segment's active pushed filters (applied in EmitFiltered). The score
  // filter needs no columnstore reader; each `.col` filter binds its column.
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
  for (const auto& p : _projections) {
    const auto* r = segment.Column(static_cast<irs::field_id>(p.column_id));
    if (r == nullptr) {
      _absent.push_back(p.output_slot);
      continue;
    }
    // A projected column that is also a `.col` filter column materializes as
    // part of its filter step (decode once into this slot, then Slice) --
    // record the slot on the filter and don't scan it again below.
    if (!p.IsExtract() &&
        _filters.AttachOutputSlot(static_cast<irs::field_id>(p.column_id),
                                  p.output_slot)) {
      if (!_rg_col) {
        _rg_col = r;
      }
      continue;
    }
    auto& c = _columns.emplace_back();
    c.slot = p.output_slot;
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
}

void HitBatcher::CollectBlocks(const irs::SegmentColumns& columns,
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

std::pair<uint64_t, duckdb::idx_t> HitBatcher::BuildSel(duckdb::idx_t first,
                                                        duckdb::idx_t n) {
  const uint64_t anchor = Row(first);
  const auto span = static_cast<duckdb::idx_t>(Row(first + n - 1) - anchor + 1);
  _sel.Initialize(_sel_data);
  for (duckdb::idx_t i = 0; i < n; ++i) {
    _sel.set_index(i, Row(first + i) - anchor);
  }
  return {anchor, span};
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
}

duckdb::idx_t HitBatcher::OpenWindow(uint64_t row) {
  SDB_ASSERT(!Ready(), "emit the pending batch before pushing more");
  if (DrainCompact()) {
    return 0;
  }
  if (_len != _group &&
      (row >= _group_rg_end || _len == STANDARD_VECTOR_SIZE)) {
    CloseGroup();
    if (Ready()) {
      return 0;
    }
  }
  if (_len == _group) {
    _group_rg_end = RgEndFor(row);
  }
  return std::min<duckdb::idx_t>(
    _group_rg_end - row,
    static_cast<duckdb::idx_t>(STANDARD_VECTOR_SIZE) - _len);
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
      duckdb::LogicalType::FLOAT,
      STANDARD_VECTOR_SIZE + irs::doc_limits::kScoresSlack);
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
  } else if (_len != 0) {
    _group_rg_end = RgEndFor(Row(0));
  }
}

void HitBatcher::CloseGroup() {
  const auto hits = _len - _group;
  if (hits == 0) {
    return;
  }
  if (HasFilters()) {
    // Filtered scans fuse filter+materialize per window in EmitFiltered
    // (RowGroup::Scan-style), so a window is never accumulated into the scratch
    // path -- it closes as its own dense batch straight from offset 0.
    SDB_ASSERT(_group == 0);
    _ready = Pending::Dense;
    _batch = _len;
    return;
  }
  const uint64_t anchor = Row(_group);
  const auto span = static_cast<duckdb::idx_t>(Row(_len - 1) - anchor + 1);
  if (hits * kDenseDensity >= span && hits >= kMinDenseBatch) {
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
  ScatterGroup(anchor, span);
  _group = _len;
  if (_len == STANDARD_VECTOR_SIZE) {
    _ready = Pending::Scratch;
    _batch = _len;
    _compact = true;
  }
}

void HitBatcher::PrefetchColumns(uint64_t anchor, duckdb::idx_t span) {
  if (_ahead_bytes == 0) {
    return;
  }
  const auto* file = _ctx ? _ctx->File() : nullptr;
  if (!file) {
    return;
  }
  _extents.clear();
  for (const auto& c : _columns) {
    c.reader->CollectBlocks(anchor, anchor + span - 1, _extents);
  }
  file->Prefetch(_extents);
  ReadAhead(*file, anchor);
}

void HitBatcher::ReadAhead(const duckdb::InputFile& file, uint64_t row) {
  if (_rg_col == nullptr || (row >= _ahead_rg_begin && row < _ahead_rg_end)) {
    return;
  }
  const auto rows = _rg_col->RowCount();
  const bool follows = row >= _ahead_rg_end && row < _ahead_next_end;
  const auto end = _rg_col->RowGroupEnd(row);
  _ahead_rg_begin = row;
  _ahead_rg_end = end;
  _ahead_next_end = end < rows ? _rg_col->RowGroupEnd(end) : end;
  if (!follows) {
    _ahead_refill = 0;
    _ahead_window = 0;
    return;
  }
  if (end < _ahead_refill) {
    return;
  }
  _ahead_window = std::min(_ahead_bytes, std::max(_ahead_window * 2, kMinAhead));
  _extents.clear();
  uint64_t bytes = 0;
  auto at = end;
  _ahead_refill = 0;
  while (at < rows && bytes < _ahead_window) {
    const auto next = _rg_col->RowGroupEnd(at);
    const auto from = _extents.size();
    for (const auto& c : _columns) {
      c.reader->CollectBlocks(at, next - 1, _extents);
    }
    for (auto i = from; i != _extents.size(); ++i) {
      bytes += _extents[i].size;
    }
    at = next;
    if (_ahead_refill == 0 && bytes * 2 >= _ahead_window) {
      _ahead_refill = at;
    }
  }
  if (_ahead_refill == 0) {
    _ahead_refill = at;
  }
  if (!_extents.empty()) {
    file.Hint(_extents, bytes);
  }
}

void HitBatcher::ScatterGroup(uint64_t anchor, duckdb::idx_t span) {
  const auto hits = _len - _group;
  PrefetchColumns(anchor, span);
  _sel.Initialize(_sel_data);
  for (duckdb::idx_t i = 0; i < hits; ++i) {
    _sel.set_index(i, Row(_group + i) - anchor);
  }
  for (auto& c : _columns) {
    auto& out = c.is_pk ? PkOut() : Scratch(c);
    MaterializeColumn(c, anchor, span, hits, _group, out, _group,
                      /*dense=*/false);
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

void HitBatcher::MaterializeColumn(Column& c, uint64_t anchor,
                                   duckdb::idx_t span, duckdb::idx_t hits,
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
  SDB_ASSERT(!dense || (at == 0 && span <= STANDARD_VECTOR_SIZE));
  if (!dense &&
      column_internal::FetchSparse(
        c.point, *_col_reader, *c.reader,
        std::span<const irs::doc_id_t>{&_docs[first], hits}, span, out, at)) {
    return;
  }
  column_internal::GatherSelected(*c.reader, *c.state, anchor, _sel, hits, span,
                                  out, at, dense);
}

HitBatcher::Batch HitBatcher::EmitFiltered(duckdb::DataChunk& output) {
  SDB_ASSERT(_ready == Pending::Dense,
             "filtered windows close as dense batches");
  Batch batch;
  batch.seg = _seg_idx;
  duckdb::idx_t count = _batch;

  // Phase 1: the score filter is the cheap one -- a comparison on the already
  // computed, in-memory scores, no columnstore read. Run it first so the `.col`
  // pass reads only survivors. Compacts the staged docs/scores in place.
  if (_score_filter != nullptr && _track_scores && count != 0) {
    count = ColFilterChain::FilterDocsScores(*_score_filter, *_score_state,
                                             _docs.data(), ScoreData(), count);
  }

  // The `.col` filters and every column materialization key their span offsets
  // off this anchor/span, so both are fixed before the doc array is compacted.
  duckdb::idx_t survivors = count;
  uint64_t anchor = 0;
  duckdb::idx_t span = 0;
  if (count != 0) {
    std::tie(anchor, span) = BuildSel(0, count);
    // Phase 2: `.col` codec filters -- the chain narrows `_sel`; a projected
    // filter column decodes straight into its output slot (Sliced below), a
    // filter-only column into private scratch. Whole-window zonemap skips a
    // dead group.
    survivors = _filters.FilterWindow(anchor, span, _sel, count, &output);
    // Map `_sel[0..survivors)` (surviving span offsets, ascending) back to the
    // doc/score arrays, compacting in place.
    if (!_filters.Empty()) {
      auto* scores = _track_scores ? ScoreData() : nullptr;
      ColFilterChain::CompactByOffsets(_sel, count, survivors, anchor,
                                       _docs.data(), scores, _docs.data(),
                                       scores);
    }
    _filters.FinishOutputs(anchor, span, _sel, survivors, output);
  }

  // Materialize the survivors of the non-filter projected columns (and PK),
  // keyed off the same anchor/span the `_sel` offsets were built against.
  if (survivors != 0) {
    PrefetchColumns(anchor, span);
  }
  for (auto& c : _columns) {
    auto& out = c.is_pk ? _pk_out->Reset() : output.data[c.slot];
    if (survivors != 0) {
      MaterializeColumn(c, anchor, span, survivors, 0, out, 0, /*dense=*/true);
    }
    if (c.is_pk) {
      batch.pk = &out;
    }
  }

  FillAbsent(output);
  FinishBatch(batch, survivors);
  return batch;
}

HitBatcher::Batch HitBatcher::Emit(duckdb::DataChunk& output) {
  SDB_ASSERT(Ready());
  if (HasFilters()) {
    return EmitFiltered(output);
  }
  Batch batch;
  batch.seg = _seg_idx;
  if (_ready == Pending::Dense) {
    const auto [anchor, span] = BuildSel(0, _batch);
    PrefetchColumns(anchor, span);
    for (auto& c : _columns) {
      auto& out = c.is_pk ? _pk_out->Reset() : output.data[c.slot];
      MaterializeColumn(c, anchor, span, _batch, 0, out, 0, /*dense=*/true);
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
