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

#include "server/execution/index_scan/table_filter_iterator.hpp"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstring>
#include <limits>
#include <numeric>
#include <utility>
#include <vector>

#include "iresearch/formats/column/codecs/registry.hpp"
#include "iresearch/formats/column/filter/window_rows.hpp"
#include "iresearch/formats/column/gather.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/search/bitset/lazy.hpp"
#include "iresearch/search/bitset/window.hpp"
#include "iresearch/search/match/vector_slots.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/math/lower_bound.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/meta/type_limits.hpp"
#include "iresearch/vector/list.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/optimizer/expression_heuristics.hpp"
#include "server/planner/expression/barrier.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/filter/expression_filter.hpp"

namespace irs {
namespace {

constexpr uint32_t kPointHeapFetches = 1024;

duckdb::SelectionVector PositionsIn(const duckdb::SelectionVector& gathered,
                                    const duckdb::SelectionVector& rows,
                                    duckdb::idx_t count) {
  duckdb::SelectionVector positions{count};
  for (duckdb::idx_t k = 0, j = 0; k < count; ++k, ++j) {
    while (gathered.get_index(j) != rows.get_index(k)) {
      ++j;
    }
    positions.set_index(k, j);
  }
  return positions;
}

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

void SetEmptyColumn(duckdb::Vector& vector) {
  vector.SetVectorType(duckdb::VectorType::CONSTANT_VECTOR);
  std::memset(duckdb::ConstantVector::GetData(vector), 0,
              duckdb::GetTypeIdSize(vector.GetType().InternalType()));
}

IRS_NO_INLINE void ListEveryRow(duckdb::SelectionVector& sel,
                                duckdb::idx_t span) {
  std::iota(sel.data(), sel.data() + span, duckdb::sel_t{0});
}

duckdb::FilterPropagateResult Verdict(const ColFilterChain::Col& c) {
  return c.checked.statistics
           ? c.expr->CheckStatistics(*c.checked.statistics, *c.state)
           : duckdb::FilterPropagateResult::NO_PRUNING_POSSIBLE;
}

void ConfigureScan(ColFilterChain::Col& c) {
  c.scan.st.dynamic_filter = c.is_dynamic;
  c.scan.st.filter_only = c.output_slots.empty();
  c.scan.column = TakingShredded(c.column);
  c.scan.projected = c.projected;
  if (c.projected) {
    c.scan.ctx->PairScans(c.field);
  }
}

}  // namespace

const ColumnReader* FilteredColumn(const ColumnReader& column,
                                   const ColFilterSpec& spec) {
  if (!spec.extract_path) {
    return &column;
  }
  return DirectExtractLeaf(column, *spec.extract_path, *spec.type);
}

void ColFilterLeaf::Prepare() {
  _query = _filter->PrepareSegment(*_segment, {});
  _filter = nullptr;
  _set = std::make_unique<detail::LazyBitset>(
    detail::MakeDocSet(_query.get(), static_cast<doc_id_t>(_segment->Docs())));
}

bool ColFilterLeaf::Contains(doc_id_t doc) {
  if (_filter) [[unlikely]] {
    Prepare();
  }
  return doc < _set->End() && _set->Contains(doc);
}

std::optional<ScanFilter> ScanFilter::Of(const duckdb::Expression& expr) {
  const auto* filter = &expr;
  if (const auto child =
        duckdb::ExpressionFilter::GetOptionalFilterChild(expr)) {
    filter = child.get();
  }
  const auto length = duckdb::ExpressionFilter::GetLengthComparison(*filter);
  if (!length || !duckdb::ExpressionFilter::IsSimpleFilterColumnRef(
                   *length->function.input)) {
    return std::nullopt;
  }
  return ScanFilter{
    .input = ScanColumn{length->IsEmptiness() ? ColumnOutput::NonZeroLength
                                              : length->function.output},
    .filter = duckdb::ExpressionFilter::CreateComparisonFilter(
      length->comparison, duckdb::Value::BIGINT(length->constant)),
    .keeps_empty = filter == &expr && length->IsEmptiness() &&
                   length->comparison == duckdb::ExpressionType::COMPARE_EQUAL,
  };
}

duckdb::TableFilterState& ColFilterStateCache::State(
  duckdb::ClientContext& context, const duckdb::TableFilter& filter) {
  auto& e = Find(filter);
  if (!e.state) {
    e.state = duckdb::ExpressionFilterState::Initialize(context, filter);
  }
  return *e.state;
}

const duckdb::MultiColumnChecker& ColFilterStateCache::MultiChecker(
  const duckdb::ExpressionFilter& filter) {
  auto& e = Find(filter);
  if (!e.multi_checker) {
    e.multi_checker = std::make_unique<duckdb::MultiColumnChecker>(filter);
  }
  return *e.multi_checker;
}

static NullVerdict TryOnNull(duckdb::ClientContext& context,
                             std::unique_ptr<duckdb::Expression> condition,
                             const duckdb::LogicalType& type) {
  duckdb::ExpressionIterator::VisitExpressionMutable<
    duckdb::BoundReferenceExpression>(
    condition, [&](const auto&, std::unique_ptr<duckdb::Expression>& column) {
      column =
        std::make_unique<duckdb::BoundConstantExpression>(duckdb::Value{type});
    });
  duckdb::Value passes;
  if (!condition->IsFoldable() ||
      !duckdb::ExpressionExecutor::TryEvaluateFoldable(context, *condition,
                                                       passes)) {
    return NullVerdict::Unknown;
  }
  return !passes.IsNull() && duckdb::BooleanValue::Get(passes)
           ? NullVerdict::Passes
           : NullVerdict::Drops;
}

NullVerdict ColFilterStateCache::OnNull(duckdb::ClientContext& context,
                                        const duckdb::TableFilter& filter,
                                        const duckdb::LogicalType& type) {
  auto& e = Find(filter);
  if (e.on_null) {
    return *e.on_null;
  }
  const auto& condition =
    *utils::downCast<duckdb::ExpressionFilter>(filter).expr;
  if (condition.CanThrow()) {
    e.on_null = TryOnNull(context, condition.Copy(), type);
    return *e.on_null;
  }
  duckdb::Vector null_row{type, 1};
  null_row.SetVectorType(duckdb::VectorType::CONSTANT_VECTOR);
  duckdb::ConstantVector::SetNull(null_row, true);
  duckdb::SelectionVector sel;
  duckdb::idx_t approved = 1;
  State(context, filter).executor->FilterSelection(sel, null_row, 1, approved);
  e.on_null = approved != 0 ? NullVerdict::Passes : NullVerdict::Drops;
  return *e.on_null;
}

irs::ColumnReader::VectorScratch& ColFilterStateCache::Scratch(
  const duckdb::TableFilter& filter, const duckdb::LogicalType& type) {
  auto& e = Find(filter);
  if (!e.scratch) {
    e.scratch = std::make_unique<irs::ColumnReader::VectorScratch>(type);
  }
  SDB_ASSERT(e.scratch->vector.GetType() == type,
             "one pushed filter evaluates one column, whose type is fixed");
  return *e.scratch;
}

duckdb::DataChunk& ColFilterStateCache::Chunk(
  duckdb::ClientContext& context, const duckdb::TableFilter& filter,
  std::span<const duckdb::LogicalType> types) {
  auto& e = Find(filter);
  if (!e.chunk) {
    e.chunk = std::make_unique<duckdb::DataChunk>();
    e.chunk->Initialize(context, types);
  }
  return *e.chunk;
}

ColFilterStateCache::Entry& ColFilterStateCache::Find(
  const duckdb::TableFilter& filter) {
  for (auto& e : _entries) {
    if (e.filter == &filter) {
      return e;
    }
  }
  return _entries.emplace_back(Entry{.filter = &filter});
}

bool ColFilterSplit::Of(std::span<const ColFilterSpec> specs,
                        duckdb::ClientContext& context,
                        ColFilterStateCache& states) {
  cheap.clear();
  checks.clear();
  duckdb::idx_t most_cheap = 0;
  auto least_check = std::numeric_limits<duckdb::idx_t>::max();
  for (const auto& spec : specs) {
    if (spec.is_score) {
      continue;
    }
    const auto& filter =
      utils::downCast<duckdb::ExpressionFilter>(*spec.filter);
    if (states.State(context, filter).can_throw ||
        duckdb::ExpressionBarrier::Contains(*filter.expr)) {
      return false;
    }
    const auto cost = duckdb::ExpressionHeuristics::Cost(filter);
    if (spec.source) {
      checks.push_back(spec);
      least_check = std::min(least_check, cost);
    } else {
      cheap.push_back(spec);
      most_cheap = std::max(most_cheap, cost);
    }
  }
  return !checks.empty() && !cheap.empty() && most_cheap <= least_check;
}

void ColFilterChain::Bind(const irs::SegmentView& segment,
                          irs::ReadContext& ctx,
                          std::span<const ColFilterSpec> specs,
                          duckdb::ClientContext& context,
                          ColFilterStateCache& states) {
  _context = &context;
  _states = &states;
  _col_reader = &segment.Base().Reader();
  _docs_count = static_cast<irs::doc_id_t>(segment.Docs());
  Clear();
  _cols.reserve(specs.size());
  for (const auto& spec : specs) {
    if (spec.is_score) {
      continue;
    }
    if (!spec.row_fields.empty()) {
      auto& row = _rows.emplace_back();
      row.evaluator = &utils::downCast<duckdb::ExpressionFilterState>(
                         states.State(context, *spec.filter))
                         .Evaluator();
      row.chunk = &states.Chunk(context, *spec.filter, spec.row_types);
      row.column = TakingShredded(ScanColumn{spec.axes});
      irs::containers::ReserveMore(row.readers, spec.row_fields.size());
      irs::containers::ReserveMore(row.scans, spec.row_fields.size());
      for (const auto field : spec.row_fields) {
        const auto* column = segment.Column(field);
        row.readers.push_back(column);
        auto& scan = row.scans.emplace_back(
          column ? column->InitScan(ctx) : irs::ColumnReader::ScanState{});
        scan.column = row.column;
      }
      row.points.resize(row.readers.size());
      row.leaves.reserve(spec.row_leaves.size());
      for (const auto& leaf : spec.row_leaves) {
        row.leaves.emplace_back(*leaf, segment);
      }
      continue;
    }
    const auto* column = segment.Column(spec.field);
    SDB_ASSERT(column, "classification resolves filters on absent columns");
    const auto& path = spec.extract_path ? *spec.extract_path : _whole;
    const auto* reader = FilteredColumn(*column, spec);
    const bool reads_shared =
      path.shared != SharedPart::None && spec.null_check == NullCheckKind::None;
    std::unique_ptr<ExtractBinding> extract;
    if (!reader || reads_shared || HasTypedFields(*column)) {
      extract = std::make_unique<ExtractBinding>(*column, ctx, path, *spec.type,
                                                 context, _shared);
      reader = column;
    }
    const auto& type = *spec.type;
    const bool list_like = type.id() == duckdb::LogicalTypeId::LIST ||
                           type.id() == duckdb::LogicalTypeId::MAP;
    const bool nested = spec.row_gather || extract || type.IsNested();
    const bool shapes = !extract && duckdb::GeoType::IsGeo(type);
    _cols.push_back(Col{
      .reader = reader,
      .field = spec.field,
      .filter = spec.filter,
      .expr = &utils::downCast<duckdb::ExpressionFilter>(*spec.filter),
      .split = nested ? nullptr : spec.split,
      .column = irs::ScanColumn{spec.axes},
      .is_dynamic = spec.is_dynamic,
      .null_check = spec.null_check,
      .list_like = list_like,
      .nested = nested,
      .shapes = shapes,
      .gathers =
        nested || (shapes && spec.null_check == irs::NullCheckKind::None),
      .row_gather = spec.row_gather,
      .state = &states.State(context, *spec.filter),
      .scan = extract ? irs::ColumnReader::ScanState{} : reader->InitScan(ctx),
      .extract_path = spec.extract_path,
      .type = spec.type,
      .extract = std::move(extract),
      .source = spec.source,
      .found = spec.source ? spec.doubtful : std::span<const DoubtfulDocs>{},
      .folds = spec.folds,
    });
  }
}

const irs::ColumnReader* ColFilterChain::WindowColumn() const noexcept {
  for (const auto& c : _cols) {
    if (!c.row_gather) {
      return c.reader;
    }
  }
  return nullptr;
}

bool ColFilterChain::AttachOutputSlot(irs::field_id field, duckdb::idx_t slot,
                                      const irs::ScanColumn& output) {
  for (auto& c : _cols) {
    if (c.field != field || c.extract_path) {
      continue;
    }
    if (output.Derived() && (c.null_check == NullCheckKind::IsNull ||
                             (c.split && c.split->keeps_empty))) {
      c.constant_slots.push_back(slot);
      return true;
    }
    const auto& stats = c.reader->MergedStatistics();
    if (!output.Derived() || (c.split && output.ForBlock(stats).Answers(
                                           c.split->input.ForBlock(stats)))) {
      auto column = output;
      column.AddAxes(c.column.Axes());
      SDB_ASSERT(c.output_slots.empty() || c.column == column);
      c.output_slots.push_back(slot);
      c.column = column;
      return true;
    }
    c.projected = output;
  }
  return false;
}

bool ColFilterChain::AttachField(const ColumnstoreProjection& projection) {
  for (auto& c : _cols) {
    if (c.extract_path && c.field == projection.column_id &&
        c.extract_path->SamePlace(projection.extract_path) &&
        *c.type == projection.type) {
      c.output_slots.push_back(projection.output_slot);
      return true;
    }
  }
  return false;
}

void ColFilterChain::FinishBind() {
  // Filter-only columns (not projected) decode into a cache-owned scratch just
  // to evaluate the predicate.
  for (auto& c : _cols) {
    if (c.split && c.output_slots.empty()) {
      c.column = c.split->input;
    }
    const bool derived = c.column.Derived();
    c.column_filter = derived ? c.split->filter.get() : c.filter;
    c.column_state =
      derived ? &_states->State(*_context, *c.column_filter) : c.state;
    if (c.output_slots.empty()) {
      c.scratch = &_states->Scratch(*c.column_filter, c.column.Type(*c.type));
    }
    if (c.gathers &&
        (!c.output_slots.empty() || c.state->can_throw || c.row_gather)) {
      c.gathered.Initialize(STANDARD_VECTOR_SIZE);
    }
    ConfigureScan(c);
  }
  if (!Empty() && !_sel_data) {
    _sel_data = std::make_shared<duckdb::SelectionData>(STANDARD_VECTOR_SIZE);
  }
  OrderFilters();
  _dense = nullptr;
  if (_rows.empty() && _cols.size() == 1) {
    const auto& c = _cols.front();
    auto* executor = c.state->executor;
    if (executor->FiltersMasks() && !c.gathers && c.output_slots.empty() &&
        !c.column.Derived() && c.null_check == NullCheckKind::None) {
      _dense = executor;
    }
  }
  _point_reads = ClassifyPointReads();
  _point_density = 1;
  for (const auto& c : _cols) {
    _point_density = std::max(_point_density, c.reader->PointDensity());
  }
  _picks_rows =
    absl::c_none_of(
      _cols,
      [](const Col& c) { return c.extract || c.reader->Type().IsNested(); }) &&
    absl::c_none_of(_rows, [](const Row& r) {
      return absl::c_any_of(r.readers, [](const auto* reader) {
        return reader && reader->Type().IsNested();
      });
    });
}

void ColFilterChain::CheckZone(Col& f, uint64_t row) {
  if (row < f.checked.end && row >= f.checked.begin) {
    return;
  }
  if (f.extract) {
    auto bounds = f.extract->BoundsAt(row);
    f.field_stats = std::move(bounds.stats);
    f.checked = {.begin = bounds.window.begin,
                 .end = bounds.window.end,
                 .statistics = f.field_stats.get()};
  } else {
    f.checked = f.reader->ZoneAt(row, f.checked);
  }
  f.verdict = Verdict(f);
}

void ColFilterChain::OrderFilters() {
  _order.resize(_cols.size());
  absl::c_iota(_order, 0);
  const auto rank = [&](uint32_t i) {
    return duckdb::ExpressionBarrier::Contains(*_cols[i].expr->expr) ? 2
           : _cols[i].state->has_failed                              ? 1
                                                                     : 0;
  };
  absl::c_stable_sort(
    _order, [&](uint32_t lhs, uint32_t rhs) { return rank(lhs) < rank(rhs); });
  _movable = absl::c_count_if(_order, [&](uint32_t i) { return rank(i) != 2; });
  const auto movable = std::span{_order}.first(_movable);
  // Reordering must not evaluate a throwing expression on rows an earlier
  // filter would have excluded (duckdb's AdaptiveFilter applies the same
  // guard); keep such chains in push order.
  const bool can_reorder =
    _movable > 1 && absl::c_none_of(movable, [&](uint32_t i) {
      return _cols[i].state->can_throw;
    });
  if (can_reorder) {
    // The learned order survives rebinding onto the next segment as long as
    // the active filter count is unchanged.
    absl::c_stable_sort(movable, [&](uint32_t lhs, uint32_t rhs) {
      return duckdb::ExpressionHeuristics::Cost(*_cols[lhs].filter) <
             duckdb::ExpressionHeuristics::Cost(*_cols[rhs].filter);
    });
    if (!_adaptive || _adaptive->GetPermutation().size() != _movable) {
      auto order = duckdb::FilterOrder::AsGiven(_movable);
      for (const auto i : movable) {
        order.costs.push_back(
          duckdb::ExpressionHeuristics::Cost(*_cols[i].filter));
      }
      _adaptive = std::make_unique<duckdb::AdaptiveFilter>(std::move(order));
    }
  } else {
    _adaptive.reset();
  }
}

duckdb::idx_t ColFilterChain::ApplyAgain(Col& f, duckdb::idx_t span,
                                         duckdb::SelectionVector& sel,
                                         duckdb::idx_t survivors,
                                         duckdb::DataChunk* output) {
  auto& values = f.output_slots.empty() ? f.scratch->vector
                                        : output->data[f.output_slots.front()];
  f.state->speculative = false;
  if (!f.gathers) {
    return codecs::FilterRows(sel, values, *f.state, span, survivors);
  }
  if (survivors == span) {
    ListEveryRow(sel, span);
  }
  auto positions = PositionsIn(f.gathered, sel, survivors);
  const auto kept = codecs::FilterRows(positions, values, *f.state,
                                       f.gathered_count, survivors);
  for (duckdb::idx_t k = 0; k < kept; ++k) {
    sel.set_index(k, f.gathered.get_index(positions.get_index(k)));
  }
  return kept;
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
  auto& f = _cols.front();
  const uint32_t first = base;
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
    CheckZone(f, row);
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

duckdb::idx_t ColFilterChain::Apply(Col& f, uint64_t anchor, duckdb::idx_t span,
                                    duckdb::SelectionVector& sel,
                                    duckdb::idx_t survivors,
                                    duckdb::DataChunk* output) {
  SDB_ASSERT(survivors == span || ListsWindowRows(sel, survivors, span));
  f.deferred = false;
  // The cached verdict is trusted even for dynamic filters: DeadUntil
  // re-evaluates them per window on every scan path, and a dynamic bound
  // only tightens -- every dynamic filter is advisory (prune-only), so a
  // one-window-stale verdict merely under-prunes, never drops a live row.
  if (f.extract || !f.nested) {
    CheckZone(f, anchor);
  }
  // A window crossing the zone boundary cannot use the zone's verdict.
  const auto z = anchor + span <= f.checked.end
                   ? f.verdict
                   : duckdb::FilterPropagateResult::NO_PRUNING_POSSIBLE;
  if (ZoneDead(z)) {
    return 0;
  }
  if (z == duckdb::FilterPropagateResult::FILTER_ALWAYS_TRUE) {
    // Nothing to evaluate this window; a projected filter column instead
    // materializes the final survivors in FinishOutputs (dense gather, no
    // predicate).
    f.deferred = !f.output_slots.empty();
    return survivors;
  }
  if (f.gathers) {
    if (survivors == span) {
      ListEveryRow(sel, span);
    }
    auto gather_span = span;
    if (f.row_gather) {
      const auto rows = f.reader->RowCount();
      while (survivors != 0 && anchor + sel.get_index(survivors - 1) >= rows) {
        --survivors;
      }
      if (survivors == 0) {
        return 0;
      }
      gather_span = sel.get_index(survivors - 1) + 1;
      const auto first = static_cast<irs::doc_id_t>(anchor);
      const auto* doubtful = f.state->speculative
                               ? nullptr
                               : DoubtfulAmong(f, first, first + gather_span,
                                               [&] { return survivors; });
      if (doubtful) {
        return ApplyToDoubtful(f, doubtful, anchor, gather_span, sel, survivors,
                               output);
      }
    }
    const bool projected = !f.output_slots.empty();
    const bool keeps_rows = projected || f.state->speculative;
    if (keeps_rows) {
      std::memcpy(f.gathered.data(), sel.data(),
                  survivors * sizeof(duckdb::sel_t));
      f.gathered_count = survivors;
    }
    const auto& rows = keeps_rows ? f.gathered : sel;
    auto& values = [&] -> duckdb::Vector& {
      if (!keeps_rows && !f.extract) {
        return ValuesToCheck(f, anchor, gather_span, rows, survivors);
      }
      auto& own =
        projected ? output->data[f.output_slots.front()] : f.scratch->Reset();
      if (f.list_like) {
        duckdb::ListVector::SetListSize(own, 0);
      }
      if (f.extract) {
        f.extract->Read({.anchor = anchor,
                         .sel = rows,
                         .count = survivors,
                         .span = gather_span},
                        own, 0, /*entire=*/true);
      } else {
        column_internal::GatherSelected(*f.reader, f.scan, anchor, rows,
                                        survivors, gather_span, own);
      }
      return own;
    }();
    duckdb::SelectionVector compact;
    auto approved = survivors;
    codecs::FilterRows(compact, values, *f.state, survivors, approved);
    if (approved != survivors) {
      sel.SliceInPlace(compact, approved);
    }
    return approved;
  }
  // The validity-only null-check evaluation produces no values, so it is
  // for filter-only columns; a projected null-check column decodes into its
  // output slot like any other filter column (it must materialize anyway).
  const bool filter_only = f.output_slots.empty();
  const auto null_check = filter_only ? f.null_check : irs::NullCheckKind::None;
  auto& target =
    filter_only ? f.scratch->Reset() : output->data[f.output_slots.front()];
  return f.reader->GatherFilter(f.scan, anchor, span, sel, survivors,
                                *f.column_state, null_check, target);
}

template<typename CountRows>
const uint64_t* ColFilterChain::DoubtfulAmong(Col& f, irs::doc_id_t begin,
                                              irs::doc_id_t end,
                                              CountRows&& rows_to_check) {
  if (const auto found = std::exchange(f.found, {}); !found.empty())
    [[unlikely]] {
    if (const auto* own = FindIf(
          found,
          [&](const DoubtfulDocs& docs) { return docs.filter == f.source; });
        own && own->docs) {
      f.doubtful.emplace(*own, _docs_count, f.folds);
    }
  }
  return f.doubtful ? f.doubtful->IfWorthListing(begin, end, rows_to_check)
                    : nullptr;
}

template<bool Gathered, typename RowAt, typename Check>
duckdb::idx_t ColFilterChain::CheckDoubtful(const uint64_t* doubtful,
                                            duckdb::idx_t count,
                                            const RowAt& row_at,
                                            Check&& check) {
  duckdb::idx_t asked = 0;
  for (duckdb::idx_t k = 0; k != count; ++k) {
    const uint64_t row = row_at(k);
    _doubtful.set_index(asked, k);
    asked += CheckBit(doubtful[row / 64], row % 64);
  }
  _certain_rows += count - asked;
  if (asked == 0) {
    return count;
  }
  duckdb::SelectionVector passed;
  const duckdb::idx_t approved = check(asked, passed);
  if (approved == asked) {
    return count;
  }
  duckdb::idx_t kept = 0;
  duckdb::idx_t next = 0;
  const auto keep_until = [&](duckdb::idx_t end) {
    for (; next != end; ++next) {
      _checked.set_index(kept++, next);
    }
  };
  for (duckdb::idx_t i = 0, good = 0; i != asked; ++i) {
    const duckdb::idx_t at = _doubtful.get_index(i);
    if (good != approved && passed.get_index(good) == (Gathered ? i : at)) {
      ++good;
      continue;
    }
    keep_until(at);
    ++next;
  }
  keep_until(count);
  return kept;
}

bool ColFilterChain::IsCheckedAhead(Col& f, const uint64_t* doubtful,
                                    uint64_t anchor, duckdb::idx_t span,
                                    const duckdb::SelectionVector& sel,
                                    duckdb::idx_t survivors) {
  constexpr duckdb::idx_t kFew = 64;
  const auto end = anchor + span;
  if (f.ahead_from <= anchor && end <= f.ahead_to) {
    return true;
  }
  if (f.state->can_throw) {
    return false;
  }
  const auto density = f.reader->PointDensity();
  const auto inside = CountBitRange(doubtful, anchor, end);
  if (!ColumnReader::AreSparse(inside, span, density)) {
    return false;
  }
  duckdb::idx_t asked = 0;
  for (duckdb::idx_t k = 0; k != survivors; ++k) {
    const auto row = anchor + sel.get_index(k);
    asked += CheckBit(doubtful[row / 64], row % 64);
  }
  if (4 * asked < 3 * inside) {
    return false;
  }
  const bool goes_on = f.ahead_from <= anchor && anchor <= f.ahead_to + span;
  f.ahead_count = std::clamp<duckdb::idx_t>(
    goes_on ? 2 * f.ahead_count : 0, std::max<duckdb::idx_t>(inside, kFew),
    STANDARD_VECTOR_SIZE);
  const auto limit = std::max<uint64_t>(
    std::min<uint64_t>(f.reader->RowGroupEnd(anchor), f.reader->RowCount()),
    end);
  doubtful = f.doubtful->Until(static_cast<doc_id_t>(limit));
  std::array<doc_id_t, STANDARD_VECTOR_SIZE> rows;
  duckdb::idx_t n = 0;
  f.ahead_from = anchor;
  f.ahead_to = limit;
  constexpr uint64_t kStep = STANDARD_VECTOR_SIZE / 64;
  for (auto w = anchor / 64; w * 64 < limit && n != f.ahead_count; ++w) {
    if (w % kStep == 0 && w * 64 >= end &&
        CountBitRange(doubtful, w * 64,
                      std::min<uint64_t>((w + kStep) * 64, limit)) *
            density >
          STANDARD_VECTOR_SIZE) {
      f.ahead_to = w * 64;
      break;
    }
    auto word = doubtful[w];
    if (w == anchor / 64) {
      word &= ~uint64_t{0} << (anchor % 64);
    }
    for (; word != 0 && n != f.ahead_count; word &= word - 1) {
      const auto row = w * 64 + std::countr_zero(word);
      if (row >= limit) {
        break;
      }
      rows[n++] = static_cast<doc_id_t>(row);
    }
  }
  if (n == f.ahead_count) {
    f.ahead_to = std::max<uint64_t>(rows[n - 1] + 1, end);
  }
  f.failed_ahead.clear();
  if (n == 0) {
    return true;
  }
  auto& points = PointsOf(f);
  auto& values = f.point_scratch->Reset();
  points.FetchRows({rows.data(), n}, values, 0);
  duckdb::SelectionVector passed;
  auto approved = n;
  const auto kept = codecs::FilterRows(passed, values, *f.state, n, approved);
  for (duckdb::idx_t k = 0, next = 0; kept != n && k != n; ++k) {
    if (next != kept && passed.get_index(next) == k) {
      ++next;
    } else {
      f.failed_ahead.push_back(rows[k]);
    }
  }
  return true;
}

duckdb::idx_t ColFilterChain::DropFailedAhead(
  const Col& f, uint64_t anchor, duckdb::idx_t span,
  const duckdb::SelectionVector& sel, duckdb::idx_t survivors) {
  auto failed =
    absl::c_lower_bound(f.failed_ahead, static_cast<doc_id_t>(anchor));
  const auto end = f.failed_ahead.end();
  if (failed == end || static_cast<uint64_t>(*failed) >= anchor + span) {
    return survivors;
  }
  duckdb::idx_t kept = 0;
  for (duckdb::idx_t k = 0; k != survivors; ++k) {
    const auto row = static_cast<doc_id_t>(anchor + sel.get_index(k));
    while (failed != end && *failed < row) {
      ++failed;
    }
    _checked.set_index(kept, k);
    kept += failed == end || *failed != row;
  }
  return kept;
}

duckdb::Vector& ColFilterChain::ValuesToCheck(
  Col& f, uint64_t anchor, duckdb::idx_t span,
  const duckdb::SelectionVector& rows, duckdb::idx_t count) {
  if (!f.reader->Type().IsNested() &&
      ColumnReader::AreSparse(count, span, f.reader->PointDensity())) {
    std::array<doc_id_t, STANDARD_VECTOR_SIZE> docs;
    for (duckdb::idx_t k = 0; k != count; ++k) {
      docs[k] = static_cast<doc_id_t>(anchor + rows.get_index(k));
    }
    auto& points = PointsOf(f);
    auto& values = f.point_scratch->Reset();
    points.FetchRows({docs.data(), count}, values, 0);
    return values;
  }
  auto& values = f.scratch->Reset();
  if (f.list_like) {
    duckdb::ListVector::SetListSize(values, 0);
  }
  column_internal::GatherSelected(*f.reader, f.scan, anchor, rows, count, span,
                                  values);
  return values;
}

duckdb::idx_t ColFilterChain::ApplyToDoubtful(Col& f, const uint64_t* doubtful,
                                              uint64_t anchor,
                                              duckdb::idx_t span,
                                              duckdb::SelectionVector& sel,
                                              duckdb::idx_t survivors,
                                              duckdb::DataChunk* output) {
  const auto row_at = [&](duckdb::idx_t k) {
    return anchor + sel.get_index(k);
  };
  const auto kept = [&] {
    if (f.output_slots.empty()) {
      if (IsCheckedAhead(f, doubtful, anchor, span, sel, survivors)) {
        _certain_rows +=
          survivors -
          std::min<duckdb::idx_t>(
            CountBitRange(doubtful, anchor, anchor + span), survivors);
        return DropFailedAhead(f, anchor, span, sel, survivors);
      }
      return CheckDoubtful<true>(
        doubtful, survivors, row_at,
        [&](duckdb::idx_t asked, duckdb::SelectionVector& passed) {
          for (duckdb::idx_t k = 0; k != asked; ++k) {
            f.gathered.set_index(k, sel.get_index(_doubtful.get_index(k)));
          }
          auto& values = ValuesToCheck(
            f, anchor, f.gathered.get_index(asked - 1) + 1, f.gathered, asked);
          auto approved = asked;
          return codecs::FilterRows(passed, values, *f.state, asked, approved);
        });
    }
    std::memcpy(f.gathered.data(), sel.data(),
                survivors * sizeof(duckdb::sel_t));
    f.gathered_count = survivors;
    auto& values = output->data[f.output_slots.front()];
    column_internal::GatherSelected(*f.reader, f.scan, anchor, f.gathered,
                                    survivors, span, values);
    return CheckDoubtful<false>(
      doubtful, survivors, row_at,
      [&](duckdb::idx_t asked, duckdb::SelectionVector& passed) {
        passed.Initialize(_doubtful);
        auto approved = asked;
        return codecs::FilterRows(passed, values, *f.state, survivors,
                                  approved);
      });
  }();
  if (kept != survivors) {
    sel.SliceInPlace(_checked, kept);
  }
  return kept;
}

duckdb::idx_t ColFilterChain::FilterWindow(uint64_t anchor, duckdb::idx_t span,
                                           duckdb::SelectionVector& sel,
                                           duckdb::idx_t survivors,
                                           duckdb::DataChunk* output) {
  SDB_ASSERT(span <= STANDARD_VECTOR_SIZE);
  _shared.NextWindow();
  duckdb::AdaptiveFilterState timing;
  if (_adaptive) {
    timing = _adaptive->BeginFilter();
  }
  Col* failed = nullptr;
  for (duckdb::idx_t i = 0; i < _movable && survivors != 0; ++i) {
    auto& f = _cols[_order[_adaptive ? _adaptive->GetPermutation()[i] : i]];
    f.state->speculative = f.state->can_throw && i + 1 < _movable;
    survivors = Apply(f, anchor, span, sel, survivors, output);
    if (std::exchange(f.state->failed, false)) {
      failed = &f;
    }
  }
  if (failed) {
    failed->state->has_failed = true;
    OrderFilters();
    if (survivors != 0) {
      survivors = ApplyAgain(*failed, span, sel, survivors, output);
    }
  }
  for (duckdb::idx_t i = _movable; i < _order.size() && survivors != 0; ++i) {
    auto& f = _cols[_order[i]];
    f.state->speculative = false;
    survivors = Apply(f, anchor, span, sel, survivors, output);
  }
  if (_adaptive) {
    _adaptive->EndFilter(timing);
  }
  SDB_ASSERT(survivors == span || ListsWindowRows(sel, survivors, span));
  return _rows.empty() ? survivors : FilterRows(anchor, span, sel, survivors);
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
  return row.evaluator->SelectExpression(chunk, _row_sel);
}

duckdb::idx_t ColFilterChain::FilterRows(uint64_t anchor, duckdb::idx_t span,
                                         duckdb::SelectionVector& sel,
                                         duckdb::idx_t survivors) {
  for (auto& row : _rows) {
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
    const auto approved = EvaluateRow(
      row, survivors,
      [&](duckdb::idx_t k) -> doc_id_t { return anchor + sel.get_index(k); });
    if (approved != survivors) {
      sel.SliceInPlace(_row_sel, approved);
    }
    survivors = approved;
  }
  return survivors;
}

duckdb::idx_t ColFilterChain::FilterRowsAt(
  Row& row, std::span<const irs::doc_id_t> docs) {
  auto& chunk = *row.chunk;
  chunk.Reset();
  for (size_t j = 0; j < row.readers.size(); ++j) {
    auto& vector = chunk.data[j];
    const auto* reader = row.readers[j];
    if (!reader) {
      SetNullColumn(vector);
      continue;
    }
    if (!row.points[j]) {
      row.points[j] = std::make_unique<irs::ColumnReader::PointReader>(
        *_col_reader, *reader, true, row.column);
    }
    row.points[j]->FetchRows(docs, vector, 0);
  }
  return EvaluateRow(row, docs.size(),
                     [&](duckdb::idx_t k) { return docs[k]; });
}

duckdb::idx_t ColFilterChain::RowsToPick(const irs::doc_id_t* docs,
                                         duckdb::idx_t n) const noexcept {
  n = _picks_rows ? std::min<duckdb::idx_t>(n, STANDARD_VECTOR_SIZE) : 0;
  duckdb::idx_t picked = 0;
  while (picked != n) {
    const auto first = static_cast<uint32_t>(docs[picked]);
    const auto end =
      static_cast<duckdb::idx_t>(GallopIndex(picked, n, [&](size_t k) {
        return static_cast<uint32_t>(docs[k]) < first + STANDARD_VECTOR_SIZE;
      }));
    if (!ColumnReader::AreSparse(end - picked,
                                 static_cast<uint32_t>(docs[end - 1]) - first,
                                 _point_density)) {
      break;
    }
    picked = end;
  }
  return picked;
}

duckdb::idx_t ColFilterChain::PickRows(irs::doc_id_t* docs,
                                       irs::score_t* scores, duckdb::idx_t n) {
  SDB_ASSERT(n <= STANDARD_VECTOR_SIZE);
  const auto keep = [&](const duckdb::SelectionVector& sel,
                        duckdb::idx_t kept) {
    for (duckdb::idx_t k = 0; kept != n && k != kept; ++k) {
      const auto from = sel.get_index(k);
      docs[k] = docs[from];
      if (scores) {
        scores[k] = scores[from];
      }
    }
    n = kept;
  };
  duckdb::AdaptiveFilterState timing;
  if (_adaptive) {
    timing = _adaptive->BeginFilter();
  }
  const auto pick = [&](Col& f, bool speculative) {
    if (f.row_gather) {
      const auto rows = f.reader->RowCount();
      while (n != 0 && static_cast<uint32_t>(docs[n - 1]) >= rows) {
        --n;
      }
    } else {
      _sel.Initialize(_sel_data);
      duckdb::idx_t live = 0;
      for (duckdb::idx_t k = 0; k != n; ++k) {
        CheckZone(f, static_cast<uint32_t>(docs[k]));
        _sel.set_index(live, k);
        live += !ZoneDead(f.verdict);
      }
      keep(_sel, live);
    }
    if (n == 0) {
      return;
    }
    auto& points = PointsOf(f);
    auto& values = f.point_scratch->Reset();
    const auto* doubtful =
      speculative
        ? nullptr
        : DoubtfulAmong(f, docs[0], docs[n - 1] + 1, [&] { return n; });
    if (doubtful) {
      f.state->speculative = false;
      keep(_checked,
           CheckDoubtful<true>(
             doubtful, n, [&](duckdb::idx_t k) { return docs[k]; },
             [&](duckdb::idx_t asked, duckdb::SelectionVector& passed) {
               std::array<doc_id_t, STANDARD_VECTOR_SIZE> rows;
               for (duckdb::idx_t k = 0; k != asked; ++k) {
                 rows[k] = docs[_doubtful.get_index(k)];
               }
               points.FetchRows({rows.data(), asked}, values, 0);
               auto approved = asked;
               return codecs::FilterRows(passed, values, *f.state, asked,
                                         approved);
             }));
      return;
    }
    points.FetchRows({docs, n}, values, 0);
    f.state->speculative = speculative;
    duckdb::SelectionVector sel;
    auto kept = n;
    codecs::FilterRows(sel, values, *f.state, n, kept);
    keep(sel, kept);
  };
  Col* failed = nullptr;
  for (duckdb::idx_t i = 0; i < _movable && n != 0; ++i) {
    auto& f = _cols[_order[_adaptive ? _adaptive->GetPermutation()[i] : i]];
    pick(f, f.state->can_throw && i + 1 < _movable);
    if (std::exchange(f.state->failed, false)) {
      failed = &f;
    }
  }
  if (failed) {
    failed->state->has_failed = true;
    OrderFilters();
    if (n != 0) {
      pick(*failed, false);
    }
  }
  for (duckdb::idx_t i = _movable; i < _order.size() && n != 0; ++i) {
    pick(_cols[_order[i]], false);
  }
  if (_adaptive) {
    _adaptive->EndFilter(timing);
  }
  for (auto& row : _rows) {
    if (n == 0) {
      break;
    }
    keep(_row_sel, FilterRowsAt(row, {docs, n}));
  }
  return n;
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
  const auto keep = [&](duckdb::idx_t survivors) {
    if (w != i) {
      std::memmove(docs + w, docs + i, survivors * sizeof(*docs));
      if (scores) {
        std::memmove(scores + w, scores + i, survivors * sizeof(*scores));
      }
    }
    w += survivors;
  };
  while (i < n) {
    if (const auto batch = RowsToPick(docs + i, n - i); batch != 0) {
      keep(PickRows(docs + i, scores ? scores + i : nullptr, batch));
      i += batch;
      continue;
    }
    // Group the ascending docs that fall in one zone: zonemap and the codec
    // filter both work per zone.
    const uint32_t anchor = docs[i];
    const uint64_t rg_end = window_col ? window_col->RowGroupEnd(anchor)
                                       : std::numeric_limits<uint64_t>::max();
    const doc_id_t limit =
      std::min<uint64_t>(rg_end, anchor + STANDARD_VECTOR_SIZE);
    const auto j = static_cast<duckdb::idx_t>(
      GallopIndex(i, n, [&](size_t k) { return docs[k] < limit; }));
    const duckdb::idx_t run = j - i;
    const auto span = static_cast<duckdb::idx_t>(docs[j - 1] - anchor + 1);
    _sel.Initialize(_sel_data);
    for (duckdb::idx_t k = 0; k < run; ++k) {
      _sel.set_index(k, docs[i + k] - anchor);
    }
    const auto survivors = FilterWindow(anchor, span, _sel, run, nullptr);
    CompactByOffsets(_sel, run, survivors, anchor, docs + i,
                     scores ? scores + i : nullptr, docs + w,
                     scores ? scores + w : nullptr);
    w += survivors;
    i = j;
  }
  return w;
}

detail::PointRead ColFilterChain::ClassifyPointReads() const noexcept {
  auto read = detail::PointRead::Row;
  for (const auto& c : _cols) {
    if (c.nested) {
      return detail::PointRead::None;
    }
    if (c.reader->PointReadsDecodeFrames()) {
      read = detail::PointRead::Vector;
    }
  }
  for (const auto& r : _rows) {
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

irs::ColumnReader::PointReader& ColFilterChain::PointsOf(Col& f) {
  SDB_ASSERT(_col_reader);
  if (!f.point) {
    f.point = std::make_unique<irs::ColumnReader::PointReader>(
      *_col_reader, *f.reader, true,
      TakingShredded(ScanColumn{f.column.Axes()}));
    f.point_scratch =
      std::make_unique<irs::ColumnReader::VectorScratch>(*f.type);
    f.point_heap = !duckdb::TypeIsConstantSize(f.type->InternalType());
    if (f.state->executor->FiltersValues()) {
      f.point_filter = f.state->executor;
    }
  }
  return *f.point;
}

bool ColFilterChain::AdmitRow(uint64_t row) {
  Col* failed = nullptr;
  const absl::Cleanup stay_behind = [&] {
    if (failed) {
      OrderFilters();
    }
  };
  const auto rejects = [&](Col& f, bool speculative) {
    duckdb::SelectionVector sel;
    duckdb::idx_t approved = 1;
    f.state->speculative = speculative;
    return codecs::FilterRows(sel, f.point_scratch->vector, *f.state, 1,
                              approved) == 0;
  };
  for (duckdb::idx_t i = 0; i < _order.size(); ++i) {
    if (i == _movable && failed && rejects(*failed, false)) {
      return false;
    }
    auto& f = _cols[_order[i]];
    auto& point = PointsOf(f);
    if (f.shapes) {
      const auto doc = static_cast<doc_id_t>(row);
      point.FetchRows({&doc, 1}, f.point_scratch->Reset(), 0);
    } else {
      auto* value = &f.point_scratch->vector;
      if (f.point_heap && ++f.point_heap_fetches == kPointHeapFetches) {
        f.point_heap_fetches = 0;
        value = &f.point_scratch->Reset();
      }
      const bool valid = point.FetchRow(row, *value, 0);
      if (f.point_filter) {
        if (!f.point_filter->FilterValue(duckdb::FlatVector::GetData(*value),
                                         valid)) {
          return false;
        }
        continue;
      }
    }
    if (rejects(f, f.state->can_throw && i < _movable)) {
      return false;
    }
    if (std::exchange(f.state->failed, false)) {
      f.state->has_failed = true;
      failed = &f;
    }
  }
  if (failed && _movable == _order.size() && rejects(*failed, false)) {
    return false;
  }
  const auto doc = static_cast<doc_id_t>(row);
  for (auto& r : _rows) {
    if (FilterRowsAt(r, {&doc, 1}) == 0) {
      return false;
    }
  }
  return true;
}

bool ColFilterChain::PicksWindow(duckdb::idx_t rows,
                                 duckdb::idx_t words) const noexcept {
  return _picks_rows &&
         ColumnReader::AreSparse(rows, words * 64, _point_density);
}

duckdb::idx_t ColFilterChain::NarrowMask(uint32_t base, const uint64_t* in,
                                         duckdb::idx_t words, uint64_t* out) {
  if (!_picks_rows) {
    return WalkMask<true>(base, in, words, out);
  }
  SDB_ASSERT(words <= kMostWindows * kVectorWords);
  std::array<doc_id_t, STANDARD_VECTOR_SIZE + doc_limits::kDocsSlack> docs;
  auto* end = docs.data();
  duckdb::idx_t kept = 0;
  const auto pick = [&] {
    const auto n = static_cast<duckdb::idx_t>(end - docs.data());
    SDB_ASSERT(n <= STANDARD_VECTOR_SIZE);
    end = docs.data();
    const auto passed = n == 0 ? 0 : PickRows(docs.data(), nullptr, n);
    for (const auto doc : std::span{docs}.first(passed)) {
      const auto bit = static_cast<uint32_t>(doc) - base;
      SetBit(out[bit / 64], bit % 64);
    }
    kept += passed;
  };
  for (duckdb::idx_t at = 0; at < words; at += kVectorWords) {
    const auto n = std::min(kVectorWords, words - at);
    const auto first = base + static_cast<uint32_t>(at * 64);
    if (PicksWindow(CountBits(in + at, n), n)) {
      end = MaterializeWords(static_cast<doc_id_t>(first), in + at, n, end);
      std::fill_n(out + at, n, uint64_t{0});
    } else {
      pick();
      kept += WalkMask<true>(first, in + at, n, out + at);
    }
  }
  pick();
  return kept;
}

duckdb::idx_t ColFilterChain::CountWaiting() {
  const auto n = std::exchange(_waiting_count, 0);
  return n == 0 ? 0 : PickRows(_waiting.data(), nullptr, n);
}

duckdb::idx_t ColFilterChain::CountLater(uint32_t base, const uint64_t* mask,
                                         duckdb::idx_t words) {
  constexpr duckdb::idx_t kAtOnce = STANDARD_VECTOR_SIZE;
  SDB_ASSERT(words * 64 <= kAtOnce);
  auto* const waiting = RoomFor(_waiting, 2 * kAtOnce + doc_limits::kDocsSlack);
  _waiting_count = static_cast<duckdb::idx_t>(
    MaterializeWords(static_cast<doc_id_t>(base), mask, words,
                     waiting + _waiting_count) -
    waiting);
  if (_waiting_count < kAtOnce) {
    return 0;
  }
  const auto kept = PickRows(waiting, nullptr, kAtOnce);
  _waiting_count -= kAtOnce;
  std::copy_n(waiting + kAtOnce, _waiting_count, waiting);
  return kept;
}

template<bool Keep>
duckdb::idx_t ColFilterChain::WalkMask(
  uint32_t base, std::conditional_t<Keep, const uint64_t*, uint64_t*> mask,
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
    const uint64_t anchor = base + off;
    if (const auto dead = DeadUntil(anchor); dead != 0) {
      if (!skip(dead - base)) {
        return total;
      }
      continue;
    }
    const uint64_t limit = window_col ? window_col->RowGroupEnd(anchor) - base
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

const uint64_t* ColFilterChain::DoubtfulWords(irs::doc_id_t base,
                                              const uint64_t* mask,
                                              duckdb::idx_t words) {
  if (base % 64 != 0 || _cols.size() != 1 || !_rows.empty() ||
      !_cols.front().output_slots.empty()) {
    return nullptr;
  }
  const auto* doubtful = DoubtfulAmong(
    _cols.front(), base, base + static_cast<irs::doc_id_t>(words * 64),
    [&] { return CountBits(mask, words); });
  return doubtful ? doubtful + base / 64 : nullptr;
}

duckdb::idx_t ColFilterChain::CountMask(irs::doc_id_t base, uint64_t* mask,
                                        duckdb::idx_t words) {
  // A count reaches the chain only with columns bound: nothing else can rule
  // a document out, so an empty chain would not have been passed at all.
  SDB_ASSERT(!Empty());
  if (_dense && AllWordsSet(mask, words)) {
    return DenseMask<false>(base, mask, words, {});
  }
  const auto* const doubtful = DoubtfulWords(base, mask, words);
  if (!doubtful && !_picks_rows) {
    return WalkMask<false>(base, mask, words, {});
  }
  SDB_ASSERT(words <= kMostWindows * kVectorWords);
  const auto windows = (words + kVectorWords - 1) / kVectorWords;
  const auto words_of = [&](duckdb::idx_t window) {
    return std::min(kVectorWords, words - window * kVectorWords);
  };
  std::array<duckdb::idx_t, kMostWindows> asked;
  duckdb::idx_t sure = 0;
  for (duckdb::idx_t window = 0; window != windows; ++window) {
    const auto at = window * kVectorWords;
    auto* const own = mask + at;
    duckdb::idx_t rows = 0;
    for (duckdb::idx_t w = 0; w != words_of(window); ++w) {
      const auto unsure = doubtful ? own[w] & doubtful[at + w] : own[w];
      sure += std::popcount(own[w] ^ unsure);
      rows += std::popcount(unsure);
      own[w] = unsure;
    }
    asked[window] = rows;
  }
  _certain_rows += sure;
  auto kept = sure;
  for (duckdb::idx_t window = 0; window != windows;) {
    if (asked[window] == 0) {
      ++window;
      continue;
    }
    auto* const own = mask + window * kVectorWords;
    const auto first = base + static_cast<uint32_t>(window * kVectorWords * 64);
    if (PicksWindow(asked[window], words_of(window))) {
      kept += CountLater(first, own, words_of(window));
      std::fill_n(own, words_of(window), uint64_t{0});
      ++window;
      continue;
    }
    const auto from = window++;
    while (window != windows && !PicksWindow(asked[window], words_of(window))) {
      ++window;
    }
    kept += CountWaiting();
    kept += WalkMask<false>(
      first, own, std::min(window * kVectorWords, words) - from * kVectorWords,
      {});
  }
  return kept;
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
  return NarrowMask(base, in, words, out);
}

void ColFilterChain::Rewind(irs::ReadContext& ctx) {
  _shared.Rewind(ctx);
  for (auto& f : _cols) {
    if (f.extract) {
      f.extract->Rewind();
      continue;
    }
    f.scan = f.reader->InitScan(ctx);
    ConfigureScan(f);
  }
  for (auto& r : _rows) {
    for (size_t j = 0; j < r.readers.size(); ++j) {
      if (r.readers[j]) {
        r.scans[j] = r.readers[j]->InitScan(ctx);
        r.scans[j].column = r.column;
      }
    }
  }
}

uint64_t ColFilterChain::DeadUntil(uint64_t row) {
  uint64_t dead_end = 0;
  for (auto& f : _cols) {
    if ((f.nested && !f.extract) || row >= f.reader->RowCount()) {
      continue;
    }
    if (f.is_dynamic && row >= f.checked.begin && row < f.checked.end) {
      f.verdict = Verdict(f);
    }
    CheckZone(f, row);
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
  for (auto& f : _cols) {
    for (const auto slot : f.constant_slots) {
      f.split ? SetEmptyColumn(output.data[slot])
              : SetNullColumn(output.data[slot]);
    }
    if (f.output_slots.empty()) {
      continue;
    }
    auto& first = output.data[f.output_slots.front()];
    if (f.extract && f.deferred) {
      f.extract->Read(
        {.anchor = anchor,
         .sel = survivors == span
                  ? *duckdb::FlatVector::IncrementalSelectionVector()
                  : sel,
         .count = survivors,
         .span = span},
        first, 0, /*entire=*/true);
    } else if (!f.deferred && f.gathers) {
      if (survivors != 0 && survivors != f.gathered_count) {
        first.Slice(PositionsIn(f.gathered, sel, survivors), survivors);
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

duckdb::idx_t ColFilterChain::FilterMaskScores(duckdb::TableFilterState& state,
                                               const uint64_t* in,
                                               uint64_t* out,
                                               const irs::score_t* scores,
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
    state.executor->FilterSelection(sel, svec, run, kept);
    uint64_t passed = 0;
    for (duckdb::idx_t k = 0; k != kept; ++k) {
      passed |= uint64_t{1} << offs[sel.get_index(k)];
    }
    out[w] = passed;
    total += kept;
  }
  return total;
}

duckdb::idx_t ColFilterChain::FilterDocsScores(duckdb::TableFilterState& state,
                                               irs::doc_id_t* docs,
                                               irs::score_t* scores,
                                               duckdb::idx_t n,
                                               bool missing_scores) {
  if (n == 0) {
    return 0;
  }
  duckdb::Vector svec{duckdb::LogicalType::FLOAT,
                      reinterpret_cast<duckdb::data_ptr_t>(scores), n};
  if (missing_scores) {
    detail::NullMissingDistances(svec, n);
  }
  // An unset selection is the identity [0,n); FilterSelection builds the
  // incremental itself, narrows to the survivors, and allocates its own
  // result buffer -- so a cheap local handle is enough (and keeps the
  // caller's selection free for the `.col` pass, which FilterSelection's
  // repoint would otherwise shrink).
  duckdb::SelectionVector score_sel;
  duckdb::idx_t kept = n;
  state.executor->FilterSelection(score_sel, svec, n, kept);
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
  Resolve(scores_out != nullptr, [&]<bool kScores> IRS_FORCE_INLINE {
    if (survivors == count) {
      if (docs_out != docs_in) {
        std::memmove(docs_out, docs_in, count * sizeof(irs::doc_id_t));
        if constexpr (kScores) {
          std::memmove(scores_out, scores_in, count * sizeof(irs::score_t));
        }
      }
      return;
    }
    const uint32_t first = anchor;
    [[maybe_unused]] duckdb::idx_t k = 0;
    for (duckdb::idx_t s = 0; s < survivors; ++s) {
      const irs::doc_id_t doc = first + sel.get_index(s);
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
