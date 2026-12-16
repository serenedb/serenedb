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

#include "iresearch/index/table_filter_iterator.hpp"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>

#include <array>
#include <bit>
#include <cstring>
#include <iresearch/common/vector/list_vector.hpp>
#include <iresearch/optimizer/expression_heuristics.hpp>
#include <iresearch/planner/filter/expression_filter.hpp>
#include <numeric>

#include "iresearch/formats/column/codecs/registry.hpp"
#include "iresearch/formats/column/filter_selection.hpp"
#include "iresearch/formats/column/internal/gather_arms.hpp"
#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/detail/lazy_bitset.hpp"
#include "iresearch/search/detail/window.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/bit_utils.hpp"
#include "iresearch/utils/containers/fixed.hpp"
#include "iresearch/utils/dispatch.hpp"
#include "iresearch/utils/lower_bound.hpp"

namespace irs {
namespace {

constexpr uint32_t kPointHeapFetches = 1024;

bool AllWordsSet(const uint64_t* words, duckdb::idx_t count) noexcept {
  for (duckdb::idx_t w = 0; w < count; ++w) {
    if (words[w] != ~uint64_t{0}) {
      return false;
    }
  }
  return true;
}

void SetNullColumn(duckdb::Vector& vector) {
  vector.SetVectorType(duckdb::VectorType::CONSTANT_VECTOR);
  duckdb::ConstantVector::SetNull(vector, true);
}

IRS_NO_INLINE void ListEveryRow(duckdb::SelectionVector& sel,
                                duckdb::idx_t span) {
  std::iota(sel.data(), sel.data() + span, duckdb::sel_t{0});
}

}  // namespace

const ColumnReader* FilteredColumn(const ColumnReader& column,
                                   const ColFilterSpec& spec) {
  if (spec.extract_path.empty()) {
    return &column;
  }
  SDB_ASSERT(spec.extract_type);
  return DirectExtractLeaf(column, spec.extract_path, *spec.extract_type);
}

void ColFilterLeaf::Prepare() {
  _query = _filter->PrepareSegment(*_segment, {.memory = *_query_memory});
  _filter = nullptr;
  if (QueryBuilder::IsEmpty(*_query)) {
    return;
  }
  _set.emplace(detail::MakeDocSet(*_plan_memory, _query.get(),
                                  static_cast<doc_id_t>(_segment->Docs())));
}

bool ColFilterLeaf::Contains(doc_id_t doc) {
  if (_filter) [[unlikely]] {
    Prepare();
  }
  return _set && doc < _set->End() && _set->Contains(doc);
}

duckdb::TableFilterState& ColFilterStateCache::State(
  duckdb::ClientContext& context, const duckdb::TableFilter& filter) {
  auto& e = Find(filter);
  if (!e.state) {
    e.state = duckdb::TableFilterState::Initialize(context, filter);
  }
  return *e.state;
}

bool ColFilterStateCache::AdmitsNull(duckdb::ClientContext& context,
                                     const duckdb::TableFilter& filter,
                                     const duckdb::LogicalType& type) {
  auto& e = Find(filter);
  if (!e.admits_null) {
    duckdb::Vector null_row{type, 1};
    null_row.SetVectorType(duckdb::VectorType::CONSTANT_VECTOR);
    duckdb::ConstantVector::SetNull(null_row, true);
    duckdb::SelectionVector sel;
    duckdb::idx_t approved = 1;
    FilterSelection(sel, null_row, State(context, filter), 1, approved);
    e.admits_null = approved != 0;
  }
  return *e.admits_null;
}

irs::ColumnReader::VectorScratch& ColFilterStateCache::Scratch(
  const duckdb::TableFilter& filter, const duckdb::LogicalType& type) {
  auto& e = Find(filter);
  if (!e.scratch) {
    e.scratch.emplace(type);
  }
  SDB_ASSERT(e.scratch->vector.GetType() == type,
             "one pushed filter evaluates one column, whose type is fixed");
  return *e.scratch;
}

duckdb::DataChunk& ColFilterStateCache::Chunk(
  const duckdb::TableFilter& filter,
  std::span<const duckdb::LogicalType> types) {
  auto& e = Find(filter);
  if (!e.chunk) {
    if (!_buffers) {
      _buffers.emplace(Allocator());
    }
    absl::Cleanup reset = [&] noexcept { e.chunk.reset(); };
    e.chunk.emplace().Initialize(_buffers->allocator, types);
    std::move(reset).Cancel();
  }
  return *e.chunk;
}

std::span<ColFilterLeaf> ColFilterStateCache::Leaves(
  const SegmentView& segment,
  std::span<const std::shared_ptr<const Filter>> leaves) {
  if (_leaves_segment != &segment) {
    _leaves.clear();
    _plan.Rewind();
    _query.Rewind();
    _leaves_segment = &segment;
  }
  auto& built = _leaves.emplace_back(
    _query, leaves.size(), std::piecewise_construct, [&](size_t i) {
      return std::forward_as_tuple(_query, _plan, *leaves[i], segment);
    });
  return built;
}

ColFilterStateCache::Entry& ColFilterStateCache::Find(
  const duckdb::TableFilter& filter) {
  for (auto& e : _entries) {
    if (e.filter == &filter) {
      return e;
    }
  }
  return _entries.emplace_back(filter);
}

void ColFilterChain::Bind(const irs::SegmentView& segment,
                          irs::ReadContext& ctx,
                          std::span<const ColFilterSpec> specs,
                          duckdb::ClientContext& context,
                          ColFilterStateCache& states) {
  _context = &context;
  _states = &states;
  _col_reader = &segment.Base().Reader();
  _read_ctx = &ctx;
  if (!_bound) {
    _bound.emplace(ctx.Allocator().Budget());
  }
  Clear();
  auto& arena = _bound->arena;
  size_t col_count = 0;
  size_t row_count = 0;
  size_t row_fields = 0;
  for (const auto& spec : specs) {
    if (spec.is_score) {
      continue;
    }
    if (spec.row_fields.empty()) {
      ++col_count;
    } else {
      ++row_count;
      row_fields += spec.row_fields.size();
    }
  }
  auto& objects = _bound->objects;
  objects = containers::Fixed<ColObjects>{arena, col_count};
  auto& cols = _bound->cols;
  cols = containers::Fixed<Col>{arena, col_count};
  auto& scans = _bound->scans;
  scans = containers::Fixed<irs::ColumnReader::ScanState>{arena, row_fields};
  auto& points = _bound->points;
  points = containers::Fixed<std::optional<irs::ColumnReader::PointReader>>{
    arena, row_fields};
  auto* rows = arena.Allocate<Row>(row_count);
  auto* readers = arena.Allocate<const irs::ColumnReader*>(row_fields);
  size_t c = 0;
  size_t r = 0;
  size_t field_at = 0;
  for (const auto& spec : specs) {
    if (spec.is_score) {
      continue;
    }
    if (!spec.row_fields.empty()) {
      const auto first = field_at;
      for (const auto field : spec.row_fields) {
        const auto* column = segment.Column(field);
        readers[field_at] = column;
        if (column) {
          scans[field_at] = column->InitScan(ctx);
        }
        ++field_at;
      }
      const auto count = spec.row_fields.size();
      std::construct_at(rows + r++,
                        Row{
                          .state = &states.State(context, *spec.filter),
                          .chunk = &states.Chunk(*spec.filter, spec.row_types),
                          .readers = {readers + first, count},
                          .scans = {scans.data() + first, count},
                          .points = {points.data() + first, count},
                          .leaves = spec.row_leaves.empty()
                                      ? std::span<ColFilterLeaf>{}
                                      : states.Leaves(segment, spec.row_leaves),
                        });
      continue;
    }
    const auto* column = segment.Column(spec.field);
    SDB_ASSERT(column != nullptr,
               "classification resolves filters on absent columns");
    auto& own = objects[c];
    const auto* reader = FilteredColumn(*column, spec);
    if (!reader) {
      own.extract.emplace();
      own.extract->Bind(*column, ctx, spec.extract_path, *spec.extract_type,
                        &context);
      reader = column;
    }
    const auto& type = own.extract ? *spec.extract_type : reader->Type();
    const bool list_like = type.id() == duckdb::LogicalTypeId::LIST ||
                           type.id() == duckdb::LogicalTypeId::MAP;
    const bool nested = spec.row_gather || own.extract || type.IsNested();
    auto& col = cols[c++];
    col = Col{
      .reader = reader,
      .field = spec.field,
      .filter = spec.filter,
      .expr = &spec.filter->Cast<duckdb::ExpressionFilter>(),
      .is_dynamic = spec.is_dynamic,
      .null_check = spec.null_check,
      .list_like = list_like,
      .nested = nested,
      .row_gather = spec.row_gather,
      .state = &states.State(context, *spec.filter),
      .scan = reader->InitScan(ctx),
      .objects = &own,
      .extract_path = spec.extract_path,
      .extract_type = spec.extract_type,
    };
    col.scan.st.dynamic_filter = spec.is_dynamic;
  }
  _bound->rows = {rows, row_count};
}

const irs::ColumnReader* ColFilterChain::WindowColumn() const noexcept {
  if (!_bound) {
    return nullptr;
  }
  for (const auto& c : _bound->cols) {
    if (!c.row_gather) {
      return c.reader;
    }
  }
  return nullptr;
}

bool ColFilterChain::AttachOutputSlot(irs::field_id field, duckdb::idx_t slot) {
  for (auto& c : Cols()) {
    if (c.field == field && c.extract_path.empty()) {
      const auto n = c.output_slots.size();
      auto* slots = reinterpret_cast<duckdb::idx_t*>(_bound->arena.Reallocate(
        c.output_slots.data(), n * sizeof(duckdb::idx_t),
        (n + 1) * sizeof(duckdb::idx_t), alignof(duckdb::idx_t)));
      slots[n] = slot;
      c.output_slots = {slots, n + 1};
      return true;
    }
  }
  return false;
}

void ColFilterChain::FinishBind() {
  const auto cols = Cols();
  // Filter-only columns (not projected) decode into a cache-owned scratch just
  // to evaluate the predicate.
  for (auto& c : cols) {
    if (c.output_slots.empty()) {
      c.scratch = &_states->Scratch(
        *c.filter, c.objects->extract ? *c.extract_type : c.reader->Type());
    } else if (c.nested) {
      c.gathered.Initialize(STANDARD_VECTOR_SIZE);
    }
  }
  if (!Empty() && !_sel_data) {
    _sel_data =
      duckdb::make_buffer<duckdb::SelectionData>(STANDARD_VECTOR_SIZE);
  }
  // Reordering must not evaluate a throwing expression on rows an earlier
  // filter would have excluded (duckdb's AdaptiveFilter applies the same
  // guard); keep such chains in push order.
  const bool can_reorder =
    cols.size() > 1 && absl::c_none_of(cols, [](const Col& c) {
      return c.expr->expr->CanThrow();
    });
  if (can_reorder) {
    // The learned order survives rebinding onto the next segment as long as
    // the active filter count is unchanged.
    absl::c_stable_sort(cols, [](const Col& lhs, const Col& rhs) {
      return duckdb::ExpressionHeuristics::Cost(*lhs.filter) <
             duckdb::ExpressionHeuristics::Cost(*rhs.filter);
    });
    if (!_adaptive || _adaptive->GetPermutation().size() != cols.size()) {
      _adaptive = MakeTrackedUnique<duckdb::AdaptiveFilter>(
        _states->Allocator(), cols.size());
    }
  } else {
    _adaptive.reset();
  }
  _dense = nullptr;
  if (Rows().empty() && cols.size() == 1) {
    const auto& c = cols.front();
    const auto& executor =
      c.state->Cast<duckdb::ExpressionFilterState>().fast_executor;
    if (executor && executor->FiltersMasks() && !c.nested && !c.list_like &&
        !c.row_gather && !c.objects->extract && c.output_slots.empty() &&
        c.null_check == NullCheckKind::None) {
      _dense = executor.get();
    }
  }
  _point_reads = ClassifyPointReads();
}

template<bool Keep>
duckdb::idx_t ColFilterChain::DenseMask(
  irs::doc_id_t base, std::conditional_t<Keep, const uint64_t*, uint64_t*> in,
  duckdb::idx_t words, utils::Need<Keep, uint64_t*> out) {
  uint64_t* mask = nullptr;
  if constexpr (Keep) {
    if (in != out) {
      std::copy_n(in, words, out);
    }
    mask = out;
  } else {
    mask = in;
  }
  auto& f = Cols().front();
  const auto first = static_cast<uint64_t>(base) - irs::doc_limits::min();
  const auto end =
    std::min<uint64_t>(first + uint64_t{words} * 64, f.reader->RowCount());
  if (end <= first) {
    std::fill_n(mask, words, uint64_t{0});
    return 0;
  }
  const auto cur = f.reader->GatherCursor(f.scan);
  SDB_ASSERT(first >= cur, "DenseMask requires ascending rows");
  if (first > cur) {
    f.reader->Skip(f.scan, first - cur);
  }
  duckdb::idx_t total = 0;
  for (uint64_t row = first; row < end;) {
    const auto n = static_cast<duckdb::idx_t>(
      std::min<uint64_t>(STANDARD_VECTOR_SIZE, end - row));
    auto* chunk = mask + (row - first) / 64;
    const auto chunk_words = (n + 63) / 64;
    if (row >= f.checked.end || row < f.checked.begin) {
      f.checked = f.reader->Locate(row, f.checked);
      const auto& stats = f.reader->DataBlocks()[f.checked.block].statistics;
      f.verdict = f.expr->CheckStatistics(stats, *f.state);
    }
    const auto z = row + n <= f.checked.end
                     ? f.verdict
                     : duckdb::FilterPropagateResult::NO_PRUNING_POSSIBLE;
    duckdb::idx_t kept = 0;
    if (ZoneDead(z)) {
      f.reader->Skip(f.scan, n);
      std::fill_n(chunk, chunk_words, uint64_t{0});
    } else if (z == duckdb::FilterPropagateResult::FILTER_ALWAYS_TRUE) {
      f.reader->Skip(f.scan, n);
      chunk[chunk_words - 1] &= TailMask(n);
      kept = CountBits(chunk, chunk_words);
    } else {
      auto& values = f.scratch->Reset();
      f.reader->Scan(f.scan, values, n);
      values.Flatten();
      _dense->FilterMask(values, n, chunk);
      kept = CountBits(chunk, chunk_words);
    }
    if constexpr (!Keep) {
      std::fill_n(chunk, chunk_words, uint64_t{0});
    }
    total += kept;
    row += n;
  }
  if (const auto filled = (end - first + 63) / 64; filled < words) {
    std::fill_n(mask + filled, words - filled, uint64_t{0});
  }
  return total;
}

duckdb::idx_t ColFilterChain::FilterWindow(uint64_t anchor, duckdb::idx_t span,
                                           duckdb::SelectionVector& sel,
                                           duckdb::idx_t survivors,
                                           duckdb::DataChunk* output) {
  SDB_ASSERT(span <= STANDARD_VECTOR_SIZE);
  duckdb::AdaptiveFilterState timing;
  if (_adaptive) {
    timing = _adaptive->BeginFilter();
  }
  const auto cols = Cols();
  for (duckdb::idx_t i = 0; i < cols.size(); ++i) {
    SDB_ASSERT(survivors == span || ListsWindowRows(sel, survivors, span));
    auto& f = cols[_adaptive ? _adaptive->GetPermutation()[i] : i];
    if (survivors == 0) {
      break;
    }
    f.deferred = false;
    // The cached verdict is trusted even for dynamic filters: DeadUntil
    // re-evaluates them per window on every scan path, and a dynamic bound
    // only tightens -- every dynamic filter is advisory (prune-only), so a
    // one-window-stale verdict merely under-prunes, never drops a live row.
    if (!f.nested && (anchor >= f.checked.end || anchor < f.checked.begin)) {
      f.checked = f.reader->Locate(anchor, f.checked);
      const auto& stats = f.reader->DataBlocks()[f.checked.block].statistics;
      f.verdict = f.expr->CheckStatistics(stats, *f.state);
    }
    // A window crossing the block boundary cannot use the block's verdict.
    const auto z = anchor + span <= f.checked.end
                     ? f.verdict
                     : duckdb::FilterPropagateResult::NO_PRUNING_POSSIBLE;
    if (ZoneDead(z)) {
      survivors = 0;
      break;
    }
    if (z == duckdb::FilterPropagateResult::FILTER_ALWAYS_TRUE) {
      // Nothing to evaluate this window; a projected filter column instead
      // materializes the final survivors in FinishOutputs (dense gather, no
      // predicate).
      f.deferred = !f.output_slots.empty();
      continue;
    }
    if (f.nested) {
      if (survivors == span) {
        ListEveryRow(sel, span);
      }
      auto gather_span = span;
      if (f.row_gather) {
        const auto rows = f.reader->RowCount();
        while (survivors != 0 &&
               anchor + sel.get_index(survivors - 1) >= rows) {
          --survivors;
        }
        if (survivors == 0) {
          break;
        }
        gather_span = sel.get_index(survivors - 1) + 1;
      }
      const bool projected = !f.output_slots.empty();
      if (projected) {
        std::memcpy(f.gathered.data(), sel.data(),
                    survivors * sizeof(duckdb::sel_t));
        f.gathered_count = survivors;
      }
      const auto& rows = projected ? f.gathered : sel;
      auto& values =
        projected ? output->data[f.output_slots.front()] : f.scratch->Reset();
      if (f.list_like) {
        duckdb::ListVector::SetListSize(values, 0);
      }
      if (auto& extract = f.objects->extract) {
        extract->MaterializeSelected(anchor, rows, survivors, values);
      } else {
        column_internal::GatherSelected(*f.reader, f.scan, anchor, rows,
                                        survivors, gather_span, values);
      }
      duckdb::SelectionVector compact;
      duckdb::idx_t approved = survivors;
      FilterSelection(compact, values, *f.state, survivors, approved);
      if (approved != survivors) {
        sel.SliceInPlace(compact, approved);
      }
      survivors = approved;
      continue;
    }
    // The validity-only null-check evaluation produces no values, so it is
    // for filter-only columns; a projected null-check column decodes into its
    // output slot like any other filter column (it must materialize anyway).
    const bool filter_only = f.output_slots.empty();
    const auto null_check =
      filter_only ? f.null_check : irs::NullCheckKind::None;
    auto& target =
      filter_only ? f.scratch->Reset() : output->data[f.output_slots.front()];
    survivors = f.reader->GatherFilter(f.scan, anchor, span, sel, survivors,
                                       *f.filter, *f.state, null_check, target);
  }
  SDB_ASSERT(survivors == span || ListsWindowRows(sel, survivors, span));
  if (_adaptive) {
    _adaptive->EndFilter(timing);
  }
  return Rows().empty() ? survivors : FilterRows(anchor, span, sel, survivors);
}

IRS_FORCE_INLINE duckdb::idx_t ColFilterChain::EvaluateRow(Row& row,
                                                           duckdb::idx_t count,
                                                           const auto& doc_of) {
  auto& chunk = *row.chunk;
  for (size_t l = 0; l < row.leaves.size(); ++l) {
    auto writer = duckdb::FlatVector::Writer<bool>(
      chunk.data[row.readers.size() + l], count);
    for (duckdb::idx_t k = 0; k < count; ++k) {
      writer.WriteValue(row.leaves[l].Contains(doc_of(k)));
    }
  }
  chunk.SetChildCardinality(count);
  auto& executor = *row.state->Cast<duckdb::ExpressionFilterState>().executor;
  return executor.SelectExpression(chunk, _row_sel);
}

duckdb::idx_t ColFilterChain::FilterRows(uint64_t anchor, duckdb::idx_t span,
                                         duckdb::SelectionVector& sel,
                                         duckdb::idx_t survivors) {
  for (auto& row : Rows()) {
    if (survivors == 0) {
      break;
    }
    auto& chunk = *row.chunk;
    chunk.Reset();
    for (size_t j = 0; j < row.readers.size(); ++j) {
      if (!row.readers[j]) {
        SetNullColumn(chunk.data[j]);
        continue;
      }
      row.readers[j]->GatherDense(row.scans[j], anchor, sel, survivors, span,
                                  chunk.data[j]);
    }
    const auto approved = EvaluateRow(row, survivors, [&](duckdb::idx_t k) {
      return static_cast<doc_id_t>(anchor + sel.get_index(k)) +
             doc_limits::min();
    });
    if (approved != survivors) {
      sel.SliceInPlace(_row_sel, approved);
    }
    survivors = approved;
  }
  return survivors;
}

bool ColFilterChain::AdmitRows(uint64_t row) {
  for (auto& r : Rows()) {
    auto& chunk = *r.chunk;
    chunk.Reset();
    for (size_t j = 0; j < r.readers.size(); ++j) {
      auto& vector = chunk.data[j];
      const auto* reader = r.readers[j];
      if (!reader) {
        SetNullColumn(vector);
        continue;
      }
      if (!r.points[j]) {
        r.points[j].emplace(*_col_reader, *reader, _read_ctx->Allocator(),
                            true);
      }
      r.points[j]->FetchRow(row, vector, 0);
    }
    if (EvaluateRow(r, 1, [&](duckdb::idx_t) {
          return static_cast<doc_id_t>(row) + doc_limits::min();
        }) == 0) {
      return false;
    }
  }
  return true;
}

duckdb::idx_t ColFilterChain::FilterDocs(irs::doc_id_t* docs,
                                         irs::score_t* scores,
                                         duckdb::idx_t n) {
  if (Empty() || n == 0) {
    return n;
  }
  const auto* const window_col = WindowColumn();
  duckdb::idx_t w = 0;
  duckdb::idx_t i = 0;
  while (i < n) {
    // Group the ascending docs that fall in one columnstore block: zonemap
    // and the codec filter both work per block.
    const uint64_t anchor = docs[i] - irs::doc_limits::min();
    const uint64_t rg_end = window_col != nullptr
                              ? window_col->RowGroupEnd(anchor)
                              : std::numeric_limits<uint64_t>::max();
    const auto limit =
      std::min<uint64_t>(rg_end, anchor + STANDARD_VECTOR_SIZE);
    const auto j = static_cast<duckdb::idx_t>(GallopIndex(i, n, [&](size_t k) {
      return docs[k] - irs::doc_limits::min() < limit;
    }));
    const duckdb::idx_t run = j - i;
    const auto span = static_cast<duckdb::idx_t>(
      (docs[j - 1] - irs::doc_limits::min()) - anchor + 1);
    _sel.Initialize(_sel_data);
    for (duckdb::idx_t k = 0; k < run; ++k) {
      _sel.set_index(k, (docs[i + k] - irs::doc_limits::min()) - anchor);
    }
    const auto survivors = FilterWindow(anchor, span, _sel, run, nullptr);
    CompactByOffsets(_sel, run, survivors, anchor, docs + i,
                     scores != nullptr ? scores + i : nullptr, docs + w,
                     scores != nullptr ? scores + w : nullptr);
    w += survivors;
    i = j;
  }
  return w;
}

detail::PointRead ColFilterChain::ClassifyPointReads() const noexcept {
  auto read = detail::PointRead::Row;
  if (!_bound) {
    return read;
  }
  for (const auto& c : _bound->cols) {
    if (c.nested) {
      return detail::PointRead::None;
    }
    if (c.reader->PointReadsDecodeFrames()) {
      read = detail::PointRead::Vector;
    }
  }
  for (const auto& r : _bound->rows) {
    for (const auto* reader : r.readers) {
      if (!reader) {
        continue;
      }
      if (reader->Type().IsNested()) {
        return detail::PointRead::None;
      }
      if (reader->PointReadsDecodeFrames()) {
        read = detail::PointRead::Vector;
      }
    }
  }
  return read;
}

bool ColFilterChain::AdmitRow(uint64_t row) {
  SDB_ASSERT(_col_reader);
  for (auto& f : Cols()) {
    auto& point = f.objects->point;
    auto& point_scratch = f.objects->point_scratch;
    if (!point) {
      point.emplace(*_col_reader, *f.reader, _read_ctx->Allocator(), true);
      point_scratch.emplace(f.reader->Type());
      f.point_heap =
        !duckdb::TypeIsConstantSize(f.reader->Type().InternalType());
      auto& executor =
        f.state->Cast<duckdb::ExpressionFilterState>().fast_executor;
      if (executor && executor->FiltersValues()) {
        f.point_filter = executor.get();
      }
    }
    auto* value = &point_scratch->vector;
    if (f.point_heap && ++f.point_heap_fetches == kPointHeapFetches) {
      f.point_heap_fetches = 0;
      value = &point_scratch->Reset();
    }
    const bool valid = point->FetchRow(row, *value, 0);
    if (f.point_filter) {
      if (!f.point_filter->FilterValue(duckdb::FlatVector::GetData(*value),
                                       valid)) {
        return false;
      }
      continue;
    }
    duckdb::SelectionVector sel;
    duckdb::idx_t approved = 1;
    FilterSelection(sel, *value, *f.state, 1, approved);
    if (approved == 0) {
      return false;
    }
  }
  return Rows().empty() || AdmitRows(row);
}

template<bool Keep>
duckdb::idx_t ColFilterChain::WalkMask(
  irs::doc_id_t base, std::conditional_t<Keep, const uint64_t*, uint64_t*> mask,
  duckdb::idx_t words, utils::Need<Keep, uint64_t*> out) {
  SDB_ASSERT(!Empty());
  duckdb::idx_t total = 0;
  const auto* const window_col = WindowColumn();
  duckdb::idx_t w = 0;
  uint64_t word = 0;
  // A word is cleared as it is loaded: what a run has consumed is never read
  // from memory again, so the load and the clear are one pass and only the
  // survivors of a `Keep` walk are written back.
  const auto load = [&] {
    while (w != words) {
      word = mask[w];
      if constexpr (Keep) {
        out[w] = 0;
      } else {
        mask[w] = 0;
      }
      ++w;
      if (word != 0) {
        return true;
      }
    }
    return false;
  };
  const auto bit = [&] {
    return (w - 1) * 64 + static_cast<uint64_t>(std::countr_zero(word));
  };
  const auto skip = [&](uint64_t end) {
    while (end >= w * 64) {
      if (!load()) {
        return false;
      }
    }
    if (const auto lo = (w - 1) * 64; end > lo) {
      word &= ~uint64_t{0} << (end - lo);
    }
    return word != 0 || load();
  };
  if (!load()) {
    return 0;
  }
  for (;;) {
    const uint64_t off = bit();
    // The row of a bit is computed from the bit, never from a base of its
    // own: bit zero of a whole segment's set stands for document zero, which
    // is no row at all.
    const uint64_t anchor = (base + off) - irs::doc_limits::min();
    if (const auto dead = DeadUntil(anchor); dead != 0) {
      if (!skip(dead + irs::doc_limits::min() - base)) {
        return total;
      }
      continue;
    }
    const uint64_t limit =
      window_col != nullptr
        ? window_col->RowGroupEnd(anchor) + irs::doc_limits::min() - base
        : std::numeric_limits<uint64_t>::max();
    _sel.Initialize(_sel_data);
    duckdb::idx_t run = 0;
    uint64_t last = off;
    bool more = true;
    for (;;) {
      if (word == ~uint64_t{0}) {
        const uint64_t first = (w - 1) * 64;
        if (first + 64 <= limit && first + 64 - off <= STANDARD_VECTOR_SIZE) {
          auto* const sel = _sel.data() + run;
          const auto rel = static_cast<uint32_t>(first - off);
          for (uint32_t i = 0; i < 64; ++i) {
            sel[i] = rel + i;
          }
          run += 64;
          last = first + 63;
          word = 0;
          if (!load()) {
            more = false;
            break;
          }
          continue;
        }
      }
      const auto b = bit();
      if (b >= limit || b - off >= STANDARD_VECTOR_SIZE) {
        break;
      }
      _sel.set_index(run, static_cast<duckdb::idx_t>(b - off));
      ++run;
      last = b;
      word &= word - 1;
      if (word == 0 && !load()) {
        more = false;
        break;
      }
    }
    const auto span = static_cast<duckdb::idx_t>(last - off + 1);
    const auto survivors = FilterWindow(anchor, span, _sel, run, nullptr);
    if constexpr (Keep) {
      for (duckdb::idx_t k = 0; k != survivors; ++k) {
        const auto b = off + _sel.get_index(k);
        out[b / 64] |= uint64_t{1} << (b % 64);
      }
    }
    total += survivors;
    if (!more) {
      return total;
    }
  }
}

duckdb::idx_t ColFilterChain::CountMask(irs::doc_id_t base, uint64_t* mask,
                                        duckdb::idx_t words) {
  // A count reaches the chain only with columns bound: nothing else can rule
  // a document out, so an empty chain would not have been passed at all.
  SDB_ASSERT(!Empty());
  if (_dense && AllWordsSet(mask, words)) {
    return DenseMask<false>(base, mask, words, {});
  }
  return WalkMask<false>(base, mask, words, {});
}

duckdb::idx_t ColFilterChain::FilterMask(irs::doc_id_t base, const uint64_t* in,
                                         uint64_t* out, duckdb::idx_t words) {
  if (Empty()) {
    // Only the computed-score filter is bound, and it has already cleared its
    // own bits; what is left is the answer.
    SDB_ASSERT(in == out);
    return CountBits(in, words);
  }
  if (_dense && AllWordsSet(in, words)) {
    return DenseMask<true>(base, in, words, out);
  }
  return WalkMask<true>(base, in, words, out);
}

void ColFilterChain::Rewind(irs::ReadContext& ctx) {
  _read_ctx = &ctx;
  for (auto& f : Cols()) {
    f.scan = f.reader->InitScan(ctx);
    f.scan.st.dynamic_filter = f.is_dynamic;
    if (auto& extract = f.objects->extract) {
      extract->Bind(*f.reader, ctx, f.extract_path, *f.extract_type, _context);
    }
  }
  for (auto& r : Rows()) {
    for (size_t j = 0; j < r.readers.size(); ++j) {
      if (r.readers[j]) {
        r.scans[j] = r.readers[j]->InitScan(ctx);
      }
    }
  }
}

uint64_t ColFilterChain::DeadUntil(uint64_t row) {
  uint64_t dead_end = 0;
  for (auto& f : Cols()) {
    if (f.nested || row >= f.reader->RowCount()) {
      continue;
    }
    const bool stale = row >= f.checked.end || row < f.checked.begin;
    if (f.is_dynamic || stale) {
      if (stale) {
        f.checked = f.reader->Locate(row, f.checked);
      }
      const auto& stats = f.reader->DataBlocks()[f.checked.block].statistics;
      f.verdict = f.expr->CheckStatistics(stats, *f.state);
    }
    if (ZoneDead(f.verdict)) {
      dead_end = std::max<uint64_t>(dead_end, f.checked.end);
    }
  }
  return dead_end;
}

void ColFilterChain::FinishOutputs(uint64_t anchor, duckdb::idx_t span,
                                   const duckdb::SelectionVector& sel,
                                   duckdb::idx_t survivors,
                                   duckdb::DataChunk& output) {
  for (auto& f : Cols()) {
    if (f.output_slots.empty()) {
      continue;
    }
    auto& first = output.data[f.output_slots.front()];
    if (f.nested) {
      if (survivors != 0 && survivors != f.gathered_count) {
        duckdb::SelectionVector map{survivors};
        for (duckdb::idx_t k = 0, j = 0; k < survivors; ++k, ++j) {
          while (f.gathered.get_index(j) != sel.get_index(k)) {
            ++j;
          }
          map.set_index(k, j);
        }
        first.Slice(map, survivors);
      }
    } else if (f.deferred) {
      if (survivors == span) {
        const auto cursor = f.reader->GatherCursor(f.scan);
        if (cursor != anchor) {
          f.reader->Skip(f.scan, anchor - cursor);
        }
        f.reader->Scan(f.scan, first, span);
      } else if (survivors != 0) {
        column_internal::GatherSelected(*f.reader, f.scan, anchor, sel,
                                        survivors, span, first);
      }
    } else if (survivors != span) {
      // survivors == span means every span row passed (offsets are strictly
      // ascending), so the decoded vector already IS the output -- skip the
      // dictionary view.
      first.Slice(sel, survivors);
    }
    for (std::size_t j = 1; j < f.output_slots.size(); ++j) {
      output.data[f.output_slots[j]].Reference(first);
    }
  }
}

duckdb::idx_t ColFilterChain::FilterMaskScores(
  const duckdb::TableFilter& /*filter*/, duckdb::TableFilterState& state,
  const uint64_t* in, uint64_t* out, const irs::score_t* scores,
  duckdb::idx_t words) {
  duckdb::idx_t total = 0;
  std::array<irs::score_t, 64> vals;
  std::array<uint8_t, 64> offs;
  for (duckdb::idx_t w = 0; w != words; ++w) {
    auto word = in[w];
    if (word == 0) {
      out[w] = 0;
      continue;
    }
    const auto base = static_cast<uint64_t>(w) * 64;
    duckdb::idx_t run = 0;
    ForEachSetBit(word, [&](uint32_t bit) IRS_FORCE_INLINE {
      offs[run] = static_cast<uint8_t>(bit);
      vals[run] = scores[base + bit];
      ++run;
    });
    duckdb::Vector svec{duckdb::LogicalType::FLOAT,
                        reinterpret_cast<duckdb::data_ptr_t>(vals.data()), run};
    duckdb::SelectionVector sel;
    duckdb::idx_t kept = run;
    FilterSelection(sel, svec, state, run, kept);
    uint64_t passed = 0;
    for (duckdb::idx_t k = 0; k != kept; ++k) {
      passed |= uint64_t{1} << offs[sel.get_index(k)];
    }
    out[w] = passed;
    total += kept;
  }
  return total;
}

duckdb::idx_t ColFilterChain::FilterDocsScores(
  const duckdb::TableFilter& filter, duckdb::TableFilterState& state,
  irs::doc_id_t* docs, irs::score_t* scores, duckdb::idx_t n) {
  if (n == 0) {
    return 0;
  }
  duckdb::Vector svec{duckdb::LogicalType::FLOAT,
                      reinterpret_cast<duckdb::data_ptr_t>(scores), n};
  // An unset selection is the identity [0,n); FilterSelection builds the
  // incremental itself, narrows to the survivors, and allocates its own
  // result buffer -- so a cheap local handle is enough (and keeps the
  // caller's selection free for the `.col` pass, which FilterSelection's
  // repoint would otherwise shrink). Scores carry no nulls, so the
  // default-valid FLAT view suffices.
  duckdb::SelectionVector score_sel;
  duckdb::idx_t kept = n;
  FilterSelection(score_sel, svec, state, n, kept);
  if (kept == n) {
    return n;
  }
  // Survivor indices are ascending, so writes never clobber unread input.
  for (duckdb::idx_t s = 0; s < kept; ++s) {
    const auto idx = score_sel.get_index(s);
    docs[s] = docs[idx];
    scores[s] = scores[idx];
  }
  return kept;
}

void ColFilterChain::CompactByOffsets(const duckdb::SelectionVector& sel,
                                      duckdb::idx_t count,
                                      duckdb::idx_t survivors, uint64_t anchor,
                                      const irs::doc_id_t* docs_in,
                                      const irs::score_t* scores_in,
                                      irs::doc_id_t* docs_out,
                                      irs::score_t* scores_out) {
  Resolve(scores_out != nullptr, [&]<bool kScores>() IRS_FORCE_INLINE {
    if (survivors == count) {
      if (docs_out != docs_in) {
        std::memmove(docs_out, docs_in, count * sizeof(irs::doc_id_t));
        if constexpr (kScores) {
          std::memmove(scores_out, scores_in, count * sizeof(irs::score_t));
        }
      }
      return;
    }
    const auto first =
      static_cast<irs::doc_id_t>(anchor) + irs::doc_limits::min();
    [[maybe_unused]] duckdb::idx_t k = 0;
    for (duckdb::idx_t s = 0; s < survivors; ++s) {
      const auto doc = first + static_cast<irs::doc_id_t>(sel.get_index(s));
      if constexpr (kScores) {
        while (docs_in[k] != doc) {
          ++k;
        }
        scores_out[s] = scores_in[k];
      }
      docs_out[s] = doc;
    }
  });
}

}  // namespace irs
