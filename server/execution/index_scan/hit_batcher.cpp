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

#include "server/execution/index_scan/hit_batcher.hpp"

#include <bit>
#include <limits>

#include "iresearch/formats/column/gather.hpp"
#include "iresearch/index/segment/reader.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "server/execution/index_scan/col_filter_share.hpp"
#include "server/function/scalar/tablefilter/filters.hpp"
#include "server/planner/filter/expression_filter.hpp"

namespace irs {
namespace {

bool IsListLike(const duckdb::LogicalType& type) noexcept {
  return type.id() == duckdb::LogicalTypeId::LIST ||
         type.id() == duckdb::LogicalTypeId::MAP;
}

bool IsDense(duckdb::idx_t hits, duckdb::idx_t span) noexcept {
  constexpr duckdb::idx_t kDensity = 32;
  constexpr duckdb::idx_t kLeastHits = 64;
  return hits * kDensity >= span && hits >= kLeastHits;
}

}  // namespace

HitBatcher::HitBatcher(std::span<const ColumnstoreProjection> projections,
                       irs::field_id pk_field_id, bool track_scores,
                       bool missing_scores, bool prefetch, bool collects)
  : _projections{projections},
    _pk_field_id{pk_field_id},
    _track_scores{track_scores},
    _missing_scores{missing_scores},
    _prefetch{prefetch},
    _collects{collects && !prefetch} {
  _columns.reserve(projections.size() + irs::field_limits::valid(pk_field_id));
  _sel_data = std::make_shared<duckdb::SelectionData>(STANDARD_VECTOR_SIZE);
  _sel.Initialize(_sel_data);
}

void HitBatcher::BeginSegment(uint32_t seg_idx, const irs::SegmentView& segment,
                              duckdb::ClientContext* context,
                              ColFilterStateCache* states,
                              std::span<const ColFilterSpec> filters,
                              bool is_measured) {
  SDB_ASSERT(Empty(), "drain the batcher before switching segments");
  SDB_ASSERT(filters.empty() || states,
             "bound filters need the worker's state cache");
  _seg_idx = seg_idx;
  _bound = true;
  _len = 0;
  _window = 0;
  _windows = 0;
  _group = 0;
  _batch = 0;
  _compact = false;
  _compact_dense = false;
  const auto read_share = LargestReadShare(_columns);
  _columns.clear();
  _filter_columns.clear();
  _absent.clear();
  _before.Clear();
  _filters.Clear();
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

  // This segment's active pushed filters (applied in EmitFiltered). The score
  // filter needs no columnstore reader; each `.col` filter binds its column.
  for (const auto& spec : filters) {
    if (spec.is_score && _track_scores) {
      _score_state = &states->State(*context, *spec.filter);
    }
  }
  if (!filters.empty()) {
    constexpr double kFewRows = 1.0 / 16;
    if (_split.Of(filters, *context, *states) &&
        sdb::connector::EstimateShare(_split.cheap) <= kFewRows) {
      _before.Bind(segment, *_ctx, _split.cheap, *context, *states);
      _before.FinishBind();
      filters = _split.checks;
    }
    _filters.Bind(segment, *_ctx, filters, *context, *states);
  }
  _rg_col = _filters.WindowColumn();

  const auto bind = [&](Column& c, const irs::ColumnReader& r,
                        const duckdb::LogicalType& type,
                        irs::ScanColumn output) {
    c.reader = &r;
    c.out_type = output.Type(type);
    c.list_like = IsListLike(type);
    c.state = std::make_unique<irs::ColumnReader::ScanState>(r.InitScan(*_ctx));
    c.state->column = irs::TakingShredded(output);
    c.state->read_share = read_share;
    if (!_rg_col) {
      _rg_col = &r;
    }
  };

  if (_pk_field_id != irs::field_limits::invalid()) {
    const auto* pk = segment.Column(_pk_field_id);
    SDB_ASSERT(pk);
    auto& c = _columns.emplace_back();
    c.is_pk = true;
    bind(c, *pk, pk->Type(), {});
    if (!_pk_out) {
      _pk_out = std::make_unique<irs::ColumnReader::VectorScratch>(pk->Type());
    }
  }
  for (size_t i = 0; i < _projections.size(); ++i) {
    const auto& p = _projections[i];
    const auto* r = is_measured && p.skips_measured
                      ? nullptr
                      : segment.Column(static_cast<irs::field_id>(p.column_id));
    if (!r) {
      _absent.push_back(p.output_slot);
      continue;
    }
    // A projected column that is also a `.col` filter column materializes as
    // part of its filter step (decode once into this slot, then Slice) --
    // record the slot on the filter and don't scan it again below.
    const bool is_filtered =
      p.IsExtract()
        ? _filters.AttachField(p)
        : _filters.AttachOutputSlot(static_cast<irs::field_id>(p.column_id),
                                    p.output_slot, p.output);
    if (is_filtered && _filters.ReadsFields()) {
      if (!_rg_col) {
        _rg_col = r;
      }
      continue;
    }
    auto& c = (is_filtered ? _filter_columns : _columns).emplace_back();
    c.slot = p.output_slot;
    c.projection = i;
    c.extract = p.NeedsBinding(*r);
    if (c.extract) {
      c.reader = r;
      c.out_type = p.type;
      c.list_like = IsListLike(c.out_type);
      c.extract_binding = std::make_unique<ExtractBinding>(
        *r, *_ctx, p.extract_path, p.type, *context, _filters.Shared());
      if (!_rg_col) {
        _rg_col = r;
      }
    } else {
      bind(c, *r, p.type.IsValid() ? p.type : r->Type(), p.output);
    }
  }

  _filters.FinishBind();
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
    _rg_cache_end = _rg_col ? _rg_col->RowGroupEnd(row)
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
  if (_len != _window &&
      (row >= _group_rg_end || _len == STANDARD_VECTOR_SIZE)) {
    CloseWindow();
    if (Ready()) {
      return 0;
    }
  }
  if (_len == _window) {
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
  CloseWindow();
  if (!Ready() && HasFilters()) {
    FilterSparse();
  }
  if (!Ready() && _len != 0) {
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
  _window = 0;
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

duckdb::idx_t HitBatcher::FilterHits(duckdb::idx_t hits) {
  auto* docs = _docs.data();
  auto* scores = _track_scores ? ScoreData() : nullptr;
  auto kept = hits;
  if (_score_state && scores) {
    kept = ColFilterChain::FilterDocsScores(*_score_state, docs, scores, kept,
                                            _missing_scores);
  }
  kept = _filters.PickRows(docs, scores, kept);
  if (const auto rest = _len - hits; rest != 0 && kept != hits) {
    std::copy_n(docs + hits, rest, docs + kept);
    if (scores) {
      std::copy_n(scores + hits, rest, scores + kept);
    }
  }
  return kept;
}

void HitBatcher::FilterSparse() {
  constexpr uint32_t kMostTogether = 64;
  const auto hits = std::exchange(_window, 0);
  if (hits == 0) {
    return;
  }
  _windows = 0;
  if (_collects) {
    _together = std::min(2 * _together, kMostTogether);
  }
  const auto kept = FilterHits(hits);
  const auto rest = _len - hits;
  if (kept != 0) {
    _len = kept;
    const uint64_t anchor = Row(0);
    ScatterGroup(anchor,
                 static_cast<duckdb::idx_t>(Row(kept - 1) - anchor + 1));
    _ready = Pending::Scratch;
    _batch = kept;
    _compact = true;
  }
  _len = kept + rest;
}

void HitBatcher::CloseWindow() {
  if (!HasFilters()) {
    CloseGroup();
    _window = _len;
    return;
  }
  if (!_before.Empty()) {
    _len = _window +
           _before.FilterDocs(_docs.data() + _window,
                              _track_scores ? ScoreData() + _window : nullptr,
                              _len - _window);
  }
  const auto hits = _len - _window;
  if (hits == 0) {
    return;
  }
  const auto span =
    static_cast<duckdb::idx_t>(Row(_len - 1) - Row(_window) + 1);
  if (!_filters.PicksRows() || IsDense(hits, span)) {
    FilterSparse();
    if (Ready()) {
      _compact_dense = true;
    } else {
      _ready = Pending::Dense;
      _batch = _len;
    }
    return;
  }
  constexpr duckdb::idx_t kFilteredTogether = 256;
  _window = _len;
  if (++_windows >= _together || _len >= kFilteredTogether) {
    FilterSparse();
  }
}

void HitBatcher::CloseDense() {
  if (_group == 0) {
    _ready = Pending::Dense;
    _batch = _len;
    return;
  }
  _ready = Pending::Scratch;
  _batch = _group;
  _compact = true;
  _compact_dense = true;
}

void HitBatcher::CloseGroup() {
  const auto hits = _len - _group;
  if (hits == 0) {
    return;
  }
  const uint64_t anchor = Row(_group);
  const auto span = static_cast<duckdb::idx_t>(Row(_len - 1) - anchor + 1);
  if (IsDense(hits, span)) {
    CloseDense();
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
    end = std::min(
      end, c.reader->CollectBlocks(anchor, anchor + span - 1, _extents));
  }
  file->Prefetch(_extents);
  _prefetched_begin = anchor;
  _prefetched_end = end;
}

void HitBatcher::ScatterGroup(uint64_t anchor, duckdb::idx_t span) {
  const auto hits = _len - _group;
  PrefetchColumns(anchor, span);
  _sel.Initialize(_sel_data);
  for (duckdb::idx_t i = 0; i < hits; ++i) {
    _sel.set_index(i, Row(_group + i) - anchor);
  }
  if (_group == 0) {
    _scratch_idx ^= 1;
    if (_scratch.empty()) {
      _scratch.resize(_projections.size());
    }
  }
  _filters.Shared().NextWindow();
  for (auto* columns : {&_columns, &_filter_columns}) {
    for (auto& c : *columns) {
      auto& scratch = c.is_pk ? _pk_out : _scratch[c.projection][_scratch_idx];
      auto& out =
        _group == 0 ? ResetScratch(scratch, c.out_type) : scratch->vector;
      MaterializeColumn(c, anchor, span, hits, _group, out, _group,
                        /*dense=*/false);
    }
  }
}

void HitBatcher::MaterializeColumn(Column& c, uint64_t anchor,
                                   duckdb::idx_t span, duckdb::idx_t hits,
                                   duckdb::idx_t first, duckdb::Vector& out,
                                   duckdb::idx_t at, bool dense) {
  if (at == 0 && c.list_like) {
    duckdb::ListVector::SetListSize(out, 0);
  }
  if (c.extract) {
    c.extract_binding->Read(
      {.anchor = anchor, .sel = _sel, .count = hits, .span = span}, out, at,
      dense);
    return;
  }
  SDB_ASSERT(!dense || (at == 0 && span <= STANDARD_VECTOR_SIZE));
  const auto* stored = c.reader->PatchBase();
  const bool shredded = (stored ? stored : c.reader)->ShreddedGeometry();
  if (!dense && (!shredded || span > STANDARD_VECTOR_SIZE) &&
      column_internal::FetchSparse(
        c.point, *_col_reader, *c.reader,
        std::span<const irs::doc_id_t>{&_docs[first], hits}, span, out, at,
        c.state->column)) {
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
  if (_score_state && _track_scores && count != 0) {
    count = ColFilterChain::FilterDocsScores(
      *_score_state, _docs.data(), ScoreData(), count, _missing_scores);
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
  if (HasFilters() && _ready == Pending::Dense) {
    return EmitFiltered(output);
  }
  Batch batch;
  batch.seg = _seg_idx;
  if (_ready == Pending::Dense) {
    const auto [anchor, span] = BuildSel(0, _batch);
    PrefetchColumns(anchor, span);
    _filters.Shared().NextWindow();
    for (auto& c : _columns) {
      auto& out = c.is_pk ? _pk_out->Reset() : output.data[c.slot];
      MaterializeColumn(c, anchor, span, _batch, 0, out, 0, /*dense=*/true);
      if (c.is_pk) {
        batch.pk = &out;
      }
    }
  } else {
    for (auto* columns : {&_columns, &_filter_columns}) {
      for (auto& c : *columns) {
        if (c.is_pk) {
          batch.pk = &_pk_out->vector;
        } else {
          output.data[c.slot].Reference(
            _scratch[c.projection][_scratch_idx]->vector);
        }
      }
    }
  }
  FillAbsent(output);
  FinishBatch(batch, _batch);
  return batch;
}

}  // namespace irs
