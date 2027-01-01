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

#include <absl/algorithm/container.h>

#include <algorithm>
#include <cmath>
#include <functional>
#include <unistd.h>
#include <cstdio>
#include <cstdlib>
#include <limits>
#include <optional>
#include <utility>
#include <vector>

#include "iresearch/formats/column/codecs/type.hpp"
#include "iresearch/formats/column/reader.hpp"
#include "iresearch/index/docs_mask/document_mask.hpp"
#include "iresearch/index/segment/reader.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/search/filters/boolean.hpp"
#include "iresearch/search/filters/term.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/math/arithmetic.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/system/number_of_cores.hpp"
#include "iresearch/utils/system/time_point.hpp"
#include "server/execution/index_scan/function.hpp"
#include "server/execution/index_scan/state.hpp"
#include "server/execution/index_scan/table_filter_iterator.hpp"
#include "server/execution/progress_data.hpp"
#include "server/execution/scan/row_group_reorderer.hpp"
#include "server/optimizer/expression_heuristics.hpp"
#include "server/planner/filter/expression_filter.hpp"
#include "server/planner/filter/state.hpp"
#include "server/session/settings/settings.hpp"

namespace sdb::connector {

SegmentRowGroups::SegmentRowGroups(const irs::SegmentView& segment,
                                   uint64_t row_group_size)
  : row_group_size{row_group_size}, docs{segment.Docs()} {
  starts = segment.Base().Reader().RowGroupStarts();
}

uint64_t DeletedRows(const irs::SegmentView& segment, uint64_t begin,
                     uint64_t end) {
  if (begin == 0 && end == segment.Docs()) {
    return end - segment.LiveDocs();
  }
  const auto* mask = segment.Deleted();
  return mask ? mask->CountInRange(begin, end) : 0;
}

irs::DocRange ScanGlobalState::RangeOf(const ScanUnit& unit) const noexcept {
  const irs::doc_id_t begin = unit.rows.begin;
  const irs::doc_id_t end = unit.rows.end;
  return {
    .begin = begin,
    .end =
      unit.rows.end == reader[unit.seg].Docs() ? irs::doc_limits::kEOF : end,
  };
}

irs::detail::FoldReach ScanGlobalState::UnitSpan(
  const ScanUnit& unit) const noexcept {
  auto& segment = segments[unit.seg];
  auto* const folds = segment.folds ? &*segment.folds : nullptr;
  if (unit.whole || (unit.rg_begin == 0 && !ordered && !in_order &&
                     !segment.skips && segment.groups.Count() <= fold_rgs)) {
    return {0, folds};
  }
  return {static_cast<irs::doc_id_t>(in_order ? unit.rows.end - unit.rows.begin
                                              : rg_size),
          folds};
}

bool ScanUnits::Add(uint32_t seg, const SegmentRowGroups& groups, UnitRows rows,
                    std::span<const uint32_t> live, bool whole,
                    uint64_t rows_before) {
  if (whole && rows.begin != 0) {
    return false;
  }
  Run run{
    .seg = seg,
    .first = _size,
    .count = 1,
    .whole = whole,
    .groups = &groups,
    .rows = rows,
    .rows_before = rows_before,
  };
  if (whole) {
    run.rows.end = groups.docs;
  } else {
    run.first_rg = rows.begin == 0 ? 0 : groups.Of(rows.begin);
    const auto end_rg =
      rows.end == groups.docs ? groups.Count() : groups.Of(rows.end - 1) + 1;
    run.count = end_rg - run.first_rg;
    if (!live.empty()) {
      const auto from = absl::c_lower_bound(live, run.first_rg) - live.begin();
      const auto end = absl::c_lower_bound(live, end_rg) - live.begin();
      if (from == end) {
        return false;
      }
      run.live = live.data() + from;
      run.count = static_cast<uint32_t>(end - from);
    }
  }
  _runs.push_back(run);
  _size += run.count;
  return true;
}

void ScanUnits::Seal(size_t segments, uint32_t workers) {
  _workers = std::max(workers, 1U);
  _left = std::make_unique<std::atomic_uint32_t[]>(segments);
  _run_groups.reserve(_runs.size() + 1);
  _run_groups.push_back(0);
  for (const auto& run : _runs) {
    _left[run.seg].fetch_add(run.count, std::memory_order_relaxed);
    _run_groups.push_back(_run_groups.back() +
                          (run.whole ? run.groups->Count() : run.count));
  }
}

void ScanUnits::Order(std::vector<duckdb::RowGroupOrderKey> keys) {
  SDB_ASSERT(keys.size() == _runs.size());
  _sorted_runs.reserve(keys.size());
  for (uint32_t run = 0; run != keys.size(); ++run) {
    _sorted_runs.push_back({keys[run], run});
  }
  absl::c_sort(_sorted_runs);
  _orders = std::make_unique<RunOrder[]>(keys.size());
}

bool ScanUnits::TakeUnit(const OrderEntry& expected, OrderCursor& cursor,
                         Range& range) {
  auto& order = _orders[expected.index];
  const auto& units = order.units;
  const auto seen = order.next.load(std::memory_order_relaxed);
  if (seen >= units.size()) {
    return false;
  }
  if (units[seen].key != expected.key) {
    cursor.runs.push({units[seen].key, expected.index});
    return false;
  }
  const auto taken = order.next.fetch_add(1, std::memory_order_relaxed);
  if (taken + 1 < units.size()) {
    cursor.runs.push({units[taken + 1].key, expected.index});
  }
  if (taken >= units.size()) {
    return false;
  }
  range = {units[taken].index, units[taken].index + 1};
  return true;
}

void ScanUnits::Slice() {
  const auto weight = [](const Run& run) -> uint64_t {
    return run.whole ? run.groups->Count() : run.count;
  };
  uint64_t total = 0;
  for (const auto& run : _runs) {
    total += weight(run);
  }
  total = std::max<uint64_t>(total, 1);
  std::vector<uint64_t> parts(_runs.size());
  uint64_t sum = 0;
  for (size_t r = 0; r != _runs.size(); ++r) {
    parts[r] = std::clamp<uint64_t>(weight(_runs[r]) * _workers / total, 1,
                                    _runs[r].count);
    sum += parts[r];
  }
  for (; sum < _workers; ++sum) {
    auto best = _runs.size();
    for (size_t r = 0; r != _runs.size(); ++r) {
      if (parts[r] < _runs[r].count &&
          (best == _runs.size() ||
           weight(_runs[r]) * parts[best] > weight(_runs[best]) * parts[r])) {
        best = r;
      }
    }
    if (best == _runs.size()) {
      break;
    }
    ++parts[best];
  }
  _slices.reserve(sum + 1);
  _slice_runs.reserve(sum);
  for (size_t r = 0; r != _runs.size(); ++r) {
    const auto& run = _runs[r];
    for (uint64_t p = 0; p != parts[r]; ++p) {
      _slices.push_back(
        run.first + static_cast<uint32_t>(uint64_t{run.count} * p / parts[r]));
      _slice_runs.push_back(static_cast<uint32_t>(r));
    }
  }
  _slices.push_back(_size);
  _slots = std::make_unique<SlotCell[]>(_workers);
}

bool ScanUnits::Claim(Slot& own, Range& range, uint32_t& run,
                      uint32_t& finished) noexcept {
  const auto slices = static_cast<uint32_t>(_slices.size() - 1);
  for (;;) {
    auto packed = own.load(std::memory_order_relaxed);
    for (auto r = Unpack(packed); r.next < r.end; r = Unpack(packed)) {
      if (own.compare_exchange_weak(packed, Pack({r.next + 1, r.end}),
                                    std::memory_order_relaxed,
                                    std::memory_order_relaxed)) {
        range = {r.next, r.next + 1};
        return true;
      }
    }
    Finished(std::exchange(finished, 0));
    if (_next.load(std::memory_order_relaxed) < slices) {
      if (const auto s = _next.fetch_add(1, std::memory_order_relaxed);
          s < slices) {
        run = _slice_runs[s];
        own.store(Pack({_slices[s], _slices[s + 1]}),
                  std::memory_order_relaxed);
        continue;
      }
    }
    if (!Steal(own, run)) {
      return false;
    }
  }
}

bool ScanUnits::Steal(Slot& own, uint32_t& run) noexcept {
  for (;;) {
    Slot* victim = nullptr;
    uint32_t most = 0;
    for (uint32_t w = 0; w != _workers; ++w) {
      auto& slot = _slots[w].range;
      const auto r = Unpack(slot.load(std::memory_order_relaxed));
      if (&slot != &own && r.end > r.next && r.end - r.next > most) {
        most = r.end - r.next;
        victim = &slot;
      }
    }
    if (!victim) {
      return false;
    }
    auto packed = victim->load(std::memory_order_relaxed);
    for (auto r = Unpack(packed); r.next < r.end; r = Unpack(packed)) {
      const auto mid = r.next + (r.end - r.next) / 2;
      if (victim->compare_exchange_weak(packed, Pack({r.next, mid}),
                                        std::memory_order_relaxed,
                                        std::memory_order_relaxed)) {
        run = RunOf(mid);
        own.store(Pack({mid, r.end}), std::memory_order_relaxed);
        return true;
      }
    }
  }
}

ScanUnits::Unread* ScanUnits::Busiest(UnreadSteps& rest) const noexcept {
  Unread* busiest = nullptr;
  for (uint32_t w = 0; w != _workers; ++w) {
    auto& unread = _slots[w].unread;
    const auto steps = unread.load(std::memory_order_relaxed);
    if (steps.Count() > rest.Count()) {
      rest = steps;
      busiest = &unread;
    }
  }
  return busiest;
}

double ScanUnits::Progress() const noexcept {
  if (Size() == 0) {
    return -1;
  }
  return duckdb::Percent(_done.load(std::memory_order_relaxed), Size());
}

namespace {

bool EveryRowQualifies(const ScanGlobalState& g) {
  if (!g.Bind().ReadsEveryRow() || g.sampling.do_system_sample) {
    return false;
  }
  if (!g.pushed_filters) {
    return true;
  }
  if (!g.pushed_filters->GetMultiColumnFilters().empty()) {
    return false;
  }
  for (const auto& entry : *g.pushed_filters) {
    if (!duckdb::ExpressionFilter::IsRootOptionalFilter(entry.Filter())) {
      return false;
    }
  }
  return true;
}

duckdb::RowGroupOrderKey OrderKey(const ScanGlobalState& g,
                                  const duckdb::BaseStatistics& stats) {
  const auto& order = *g.Bind().scan_order;
  return duckdb::RowGroupOrderKeys::Get(stats, order.order_by, order.order_type,
                                        order.null_order);
}

const irs::ColumnReader* OrderColumn(const ScanGlobalState& g, uint32_t seg) {
  const auto* column = g.reader[seg].Column(g.Bind().scan_order->column);
  return column && column->MergedStatistics().GetType() == g.order_type
           ? column
           : nullptr;
}

duckdb::RowGroupOrderKey SegmentKey(const ScanGlobalState& g, uint32_t seg) {
  if (const auto* column = OrderColumn(g, seg)) {
    return OrderKey(g, column->MergedStatistics());
  }
  return duckdb::RowGroupOrderKeys::Null(g.Bind().scan_order->null_order);
}

bool IsNullKey(const ScanGlobalState& g, const duckdb::RowGroupOrderKey& key) {
  return duckdb::RowGroupOrderKeys::IsNull(key,
                                           g.Bind().scan_order->null_order);
}

duckdb::RowGroupOrderKey RowGroupKey(const ScanGlobalState& g,
                                     const irs::ColumnReader& column,
                                     const UnitRows& rows, irs::BlockWindow& w,
                                     LeastKeys& least) {
  auto best = duckdb::RowGroupOrderKey();
  for (auto row = rows.begin; row < rows.end; row = w.end) {
    w = column.Locate(row, w);
    const auto key = OrderKey(g, column.DataBlocks()[w.block].statistics);
    if (row == rows.begin || key < best) {
      best = key;
    }
    if (least.K() != 0 && rows.begin <= w.begin && w.end <= rows.end &&
        !IsNullKey(g, key)) {
      least.Add(key);
    }
  }
  return best;
}

bool HoldsItsKeys(const ScanGlobalState& g, uint32_t seg,
                  const irs::ColumnReader* column) {
  const auto& sub = g.reader[seg];
  return column && !column->Patched() && !column->DataBlocks().empty() &&
         column->RowCount() == sub.Docs() && sub.LiveDocs() == sub.Docs();
}

LeastKeys KeysWanted(const ScanGlobalState& g) {
  const auto& order = *g.Bind().scan_order;
  const bool of_groups = order.group_limit.IsValid();
  const auto& limit = of_groups ? order.group_limit : order.row_limit;
  if (!limit.IsValid() || order.keeps_any_groups || !EveryRowQualifies(g)) {
    return {};
  }
  const bool nulls_first =
    order.null_order == duckdb::OrderByNullType::NULLS_FIRST;
  uint64_t blocks = 0;
  for (const auto seg : g.segment_order) {
    const auto* column = OrderColumn(g, seg);
    if (nulls_first && column && column->MergedStatistics().CanHaveNull()) {
      return {};
    }
    blocks += HoldsItsKeys(g, seg, column) ? column->DataBlocks().size() : 0;
  }
  return limit.GetIndex() <= blocks ? LeastKeys{limit.GetIndex(), of_groups}
                                    : LeastKeys{};
}

void NoteKeys(ScanGlobalState& g, const LeastKeys& found) {
  auto& known = g.known_keys;
  const absl::MutexLock lock{&known.lock};
  known.least.Add(found);
  const auto* last = known.least.NearWorst();
  if (!last) {
    return;
  }
  known.last.SetIf(*last, std::less<>{});
  const auto& filter = g.order_dynamic_filter;
  if (!filter || filter->type != g.order_type ||
      !duckdb::RowGroupOrderKeys::HoldValuesOf(g.order_type)) {
    return;
  }
  using Keys = duckdb::RowGroupOrderKeys;
  const auto& order = *g.Bind().scan_order;
  filter->SetValue(
    g.order_strict
      ? Keys::ValueBehind(*last, g.order_type, order.order_type,
                          order.null_order)
      : Keys::ValueOf(*last, g.order_type, order.order_type, order.null_order));
}

std::shared_ptr<duckdb::DynamicFilterData> FindOrderDynamicFilter(
  const ScanGlobalState& g) {
  const auto& order = *g.Bind().scan_order;
  const bool descending = order.order_type == duckdb::OrderType::DESCENDING;
  for (const auto& cf : g.col_filters) {
    if (!cf.is_dynamic || cf.field != order.column) {
      continue;
    }
    auto dyn =
      duckdb::ExpressionFilter::GetOptionalDynamicFilterData(*cf.filter);
    if (!dyn) {
      continue;
    }
    const auto cmp = dyn->comparison_type;
    const bool monotone =
      descending ? cmp == duckdb::ExpressionType::COMPARE_GREATERTHAN ||
                     cmp == duckdb::ExpressionType::COMPARE_GREATERTHANOREQUALTO
                 : cmp == duckdb::ExpressionType::COMPARE_LESSTHAN ||
                     cmp == duckdb::ExpressionType::COMPARE_LESSTHANOREQUALTO;
    if (monotone) {
      return dyn;
    }
  }
  return nullptr;
}

const duckdb::RowGroupOrderKey* OrderBound(const ScanGlobalState& g,
                                           ScanLocalState& l) {
  const auto& dyn = g.order_dynamic_filter;
  if (!dyn) {
    return nullptr;
  }
  auto& bound = l.order_bound;
  if (bound.constant.TryRefresh(dyn->Constant())) {
    auto constant = bound.constant ? *bound.constant : duckdb::Value{};
    if (bound.constant && constant.type() != g.order_type) {
      auto cast = constant.DefaultTryCastAs(g.order_type, nullptr, true);
      constant = cast ? std::move(*cast) : duckdb::Value{};
    }
    bound.valid = !constant.IsNull();
    if (bound.valid) {
      const auto& order = *g.Bind().scan_order;
      bound.key = duckdb::RowGroupOrderKeys::Get(constant, order.order_type,
                                                 order.null_order);
    }
  }
  return bound.valid ? &bound.key : nullptr;
}

auto OrderPruned(const ScanGlobalState& g, ScanLocalState& l) {
  l.last_key.Refresh(g.known_keys.last);
  const auto* const last = l.last_key ? &*l.last_key : nullptr;
  const auto* const bound = OrderBound(g, l);
  return [&g, last, bound](const duckdb::RowGroupOrderKey& key) {
    if (IsNullKey(g, key)) {
      return false;
    }
    if (last && *last < key) {
      return true;
    }
    if (!bound) {
      return false;
    }
    const auto order = key <=> *bound;
    return order > 0 || (order == 0 && g.order_strict);
  };
}

auto KeysOfRuns(ScanGlobalState& g) {
  return [&g](const duckdb::RowGroupOrderKey& segment_key,
              std::span<const ScanUnit> run,
              std::span<duckdb::RowGroupOrderKey> keys) {
    const auto seg = run.front().seg;
    const auto* column = OrderColumn(g, seg);
    auto least =
      HoldsItsKeys(g, seg, column) ? g.known_keys.wanted : LeastKeys{};
    irs::BlockWindow window;
    for (size_t i = 0; i != run.size(); ++i) {
      const bool reads_blocks = column && (!run[i].whole || least.K() != 0);
      keys[i] = reads_blocks
                  ? RowGroupKey(g, *column, run[i].rows, window, least)
                  : segment_key;
    }
    if (least.K() != 0) {
      NoteKeys(g, least);
    }
  };
}

void OrderUnits(ScanGlobalState& g,
                std::vector<duckdb::RowGroupOrderKey> keys) {
  if (g.order_dynamic_filter) {
    const auto cmp = g.order_dynamic_filter->comparison_type;
    g.order_strict =
      g.Bind().scan_order->column_type == duckdb::OrderByColumnType::NUMERIC &&
      (cmp == duckdb::ExpressionType::COMPARE_LESSTHAN ||
       cmp == duckdb::ExpressionType::COMPARE_GREATERTHAN);
  }
  g.known_keys.wanted = KeysWanted(g);
  if (g.known_keys.wanted.K() != 0) {
    const absl::MutexLock lock{&g.known_keys.lock};
    g.known_keys.least = g.known_keys.wanted;
  }
  g.ordered = true;
  g.units.Order(std::move(keys));
  if (!g.remote) {
    g.units.OrderFewRuns(KeysOfRuns(g));
  }
}

uint64_t WindowsFor(const ScanGlobalState& g, uint64_t rows) {
  uint64_t windows = 0;
  for (const auto seg : g.segment_order) {
    const auto& sub = g.reader[seg];
    const uint64_t live = sub.LiveDocs();
    if (const auto found = std::min(rows, live)) {
      windows +=
        irs::math::DivCeil64(found * sub.Docs(), live * STANDARD_VECTOR_SIZE);
      rows -= found;
    }
  }
  return windows;
}

bool ConstantCount(const irs::Filter& filter) {
  if (filter.type() == irs::Type<irs::ByTerm>::id()) {
    return true;
  }
  if (filter.type() != irs::Type<irs::BooleanFilter>::id()) {
    return false;
  }
  const auto& boolean = irs::utils::downCast<irs::BooleanFilter>(filter);
  size_t terms = 0;
  size_t others = 0;
  for (const auto occur :
       {irs::Occur::Must, irs::Occur::Should, irs::Occur::MustNot}) {
    terms += boolean.Terms(occur).size();
    for (const auto& child : boolean.Filters(occur)) {
      if (child && child->type() == irs::Type<irs::ByTerm>::id()) {
        ++terms;
      } else {
        ++others;
      }
      if (terms > 1 || others > 0) {
        return false;
      }
    }
  }
  return terms == 1 && others == 0;
}

std::optional<uint64_t> UniqueBound(const ScanGlobalState& g,
                                    const irs::Filter* where) {
  const auto& bind = g.Bind();
  std::optional<uint64_t> bound;
  const auto tighten = [&](std::optional<uint64_t> rows) {
    if (rows) {
      bound = bound ? std::min(*bound, *rows) : *rows;
    }
  };
  if (where) {
    tighten(UniqueMatchBound(bind, *where));
  }
  for (const auto& cf : g.col_filters) {
    if (!cf.is_score && !cf.optional && !cf.row_gather &&
        cf.extract_path.empty() && cf.row_fields.empty()) {
      tighten(UniqueColumnBound(bind, cf.field,
                                *duckdb::ExpressionFilter::GetExpressionFilter(
                                   *cf.filter, "UniqueBound")
                                   .expr));
    }
  }
  return bound;
}

duckdb::idx_t CostOfFilters(const ScanGlobalState& g) {
  return absl::c_accumulate(
    g.col_filters, duckdb::idx_t{0},
    [](duckdb::idx_t cost, const auto& column) {
      return std::saturating_add(
        cost, duckdb::ExpressionHeuristics::Cost(*column.filter));
    });
}

bool GainsFromSiblings(const ScanGlobalState& g) {
  constexpr duckdb::idx_t kMostKept = duckdb::idx_t{1} << 17;
  constexpr duckdb::idx_t kCostly = 50;
  const auto& order = *g.Bind().scan_order;
  const auto& kept =
    order.group_limit.IsValid() ? order.group_limit : order.row_limit;
  return !kept.IsValid() || kept.GetIndex() > kMostKept ||
         !duckdb::TypeIsConstantSize(g.order_type.InternalType()) ||
         std::saturating_add(CostOfFilters(g), order.cost_above) >= kCostly;
}

bool RunsOneThreadPerCore(const ScanGlobalState& g, uint64_t threads) {
  constexpr size_t kBlocksAsked = 8;
  constexpr double kFewRowsPerThread = 3;
  constexpr duckdb::idx_t kMostGroupsOfSibling = 5000;
  if (g.remote || g.total_segments == 0 || GainsFromSiblings(g)) {
    return false;
  }
  uint64_t rows = 0;
  uint64_t bytes = 0;
  for (size_t i = 0; i != kBlocksAsked; ++i) {
    const auto seg = static_cast<uint32_t>(i * g.total_segments / kBlocksAsked);
    const auto* const file = g.reader[seg].Base().Reader().File();
    const auto* const column = OrderColumn(g, seg);
    if (!file || !column || column->DataBlocks().empty()) {
      continue;
    }
    const auto blocks = column->DataBlocks();
    const auto& block =
      blocks[(2 * i + 1) * blocks.size() / (2 * kBlocksAsked)];
    const auto codec = block.codec->type;
    if ((irs::codecs::IsForm(codec) &&
         irs::codecs::LeafOf(codec) != irs::codecs::ByteCodec::None) ||
        (block.byte_size != 0 && !file->IsResident(block.file_offset, 1))) {
      return false;
    }
    rows += block.tuple_count;
    bytes += block.byte_size;
  }
  const auto& order = *g.Bind().scan_order;
  if (rows == 0 || (order.single_key && !order.group_limit.IsValid())) {
    return true;
  }
  const double most_keys =
    std::exp2(8 * static_cast<double>(bytes) / static_cast<double>(rows));
  if (order.group_limit.IsValid() &&
      order.group_limit.GetIndex() > kMostGroupsOfSibling &&
      most_keys > static_cast<double>(order.group_limit.GetIndex())) {
    return true;
  }
  const auto table_rows = absl::c_accumulate(
    g.reader, uint64_t{0}, [](uint64_t sum, const irs::SegmentView& segment) {
      return sum + segment.LiveDocs();
    });
  return static_cast<double>(table_rows) / most_keys <
         kFewRowsPerThread * static_cast<double>(threads);
}

bool KnowsDifferentRows(const ScanGlobalState& g) {
  return !g.pushed_filters ||
         (g.pushed_filters->FilterCount() == 1 &&
          g.cs_projections.size() == 1 &&
          g.pushed_filters->HasFilter(
            duckdb::ProjectionIndex{g.cs_projections.front().output_slot}));
}

uint64_t CountDifferentRows(const ScanGlobalState& g) {
  const bool alone = g.cs_projections.size() == 1;
  uint64_t rows = 0;
  for (const auto seg : g.segment_order) {
    const auto& sub = g.reader[seg];
    uint64_t different = 1;
    for (const auto& projection : g.cs_projections) {
      const auto* column =
        sub.Column(static_cast<irs::field_id>(projection.column_id));
      if (column) {
        different += projection.IsExtract() || sub.HasDeletes()
                       ? sub.Docs()
                       : column->DifferentRows(alone);
      }
    }
    rows += std::min<uint64_t>(different, sub.Docs());
  }
  return rows;
}

void SizeChunks(ScanGlobalState& g) {
  const auto& hint = *g.distinct_hint;
  const auto share = irs::math::DivCeil64(hint.limit, g.workers);
  const bool is_small = hint.limit < STANDARD_VECTOR_SIZE;
  g.largest_chunk = STANDARD_VECTOR_SIZE;
  if (hint.ends_at_limit) {
    g.largest_chunk =
      is_small ? STANDARD_VECTOR_SIZE / 4
               : std::clamp<uint64_t>(share / 8, STANDARD_VECTOR_SIZE / 32,
                                      STANDARD_VECTOR_SIZE);
    g.short_chunks_until = std::min<uint64_t>(hint.limit, 2 * share);
  }
  g.first_chunk = std::min<uint64_t>(
    is_small ? hint.limit : irs::math::DivCeil64(share, 4), g.largest_chunk);
}

struct PlacedRun {
  uint32_t seg = 0;
  UnitRows rows;
  uint64_t place = 0;
};

std::vector<PlacedRun> RunsByPlace(const ScanGlobalState& g) {
  std::vector<PlacedRun> placed;
  for (uint32_t seg = 0; seg != g.total_segments; ++seg) {
    if (!g.segments[seg].planned && !g.NumbersRows()) {
      continue;
    }
    const auto& entry = *g.view.version->entries[seg];
    irs::containers::ReserveMore(placed, entry.runs->size());
    search::ForEachRun(*entry.runs, entry.Docs(),
                       [&](uint64_t begin, uint64_t end, uint64_t place) {
                         placed.push_back({
                           .seg = seg,
                           .rows = {.begin = begin, .end = end},
                           .place = place,
                         });
                       });
  }
  absl::c_sort(placed, [](const PlacedRun& l, const PlacedRun& r) {
    return l.place < r.place;
  });
  return placed;
}

}  // namespace

void BuildClaimPlan(ScanGlobalState& g, duckdb::ClientContext& context) {
  const auto& bind = g.Bind();
  const bool ordered = bind.scan_order && EmitsUnits(g.shape) && !g.in_order;
  if (ordered) {
    g.order_type = bind.ColumnTypeById(bind.scan_order->column);
    g.order_dynamic_filter = FindOrderDynamicFilter(g);
  }

  g.rg_size = bind.relation.RowGroupSize();

  auto threads =
    static_cast<uint64_t>(duckdb::TaskScheduler::QueryThreads(context));
  if (ordered && g.shape == ScanShape::ColScan &&
      RunsOneThreadPerCore(g, threads)) {
    threads =
      std::min(threads, static_cast<uint64_t>(irs::CountCoresOfAffinity()));
  }

  g.segments = std::make_unique<ScanSegment[]>(g.total_segments);
  size_t row_groups = 0;
  for (uint32_t seg = 0; seg != g.total_segments; ++seg) {
    auto& segment = g.segments[seg];
    segment.groups = SegmentRowGroups{g.reader[seg], g.rg_size};
    row_groups += segment.groups.Count();
  }
  const bool limit_prunes =
    ordered && bind.scan_order->row_limit.IsValid() && EveryRowQualifies(g);
  const bool order_prunes =
    ordered && (bind.scan_order->Skips() || limit_prunes);
  std::vector<uint32_t> live;
  std::vector<std::span<const uint32_t>> live_rgs;
  if (order_prunes || bind.partitions_to_scan) {
    live.reserve(row_groups);
    live_rgs.resize(g.total_segments);
    for (uint32_t seg = 0; seg != g.total_segments; ++seg) {
      g.segments[seg].skips = true;
    }
    auto open = g.total_segments;
    size_t open_begin = 0;
    const auto close = [&] {
      if (open == g.total_segments) {
        return;
      }
      auto& segment = g.segments[open];
      const auto count = live.size() - open_begin;
      if (count == segment.groups.Count()) {
        live.resize(open_begin);
        segment.skips = false;
      } else {
        live_rgs[open] = {live.data() + open_begin, count};
      }
    };
    SelectScannedRowGroups(bind, g.reader, order_prunes, limit_prunes,
                           [&](ScanRowGroup position) {
                             if (position.seg != open) {
                               close();
                               open = position.seg;
                               open_begin = live.size();
                             }
                             live.push_back(position.rg);
                           });
    close();
  }
  const auto live_count = [&](uint32_t seg) {
    const auto& segment = g.segments[seg];
    return segment.skips ? static_cast<uint32_t>(live_rgs[seg].size())
                         : segment.groups.Count();
  };
  std::erase_if(g.segment_order,
                [&](uint32_t seg) { return live_count(seg) == 0; });

  const auto& version = *g.view.version;
  if (!ordered && !g.in_order) {
    const bool one_reader_in_order =
      version.insertion_order &&
      (threads == 1 || version.LiveDocs() <= g.rg_size) &&
      duckdb::Settings::Get<duckdb::PreserveInsertionOrderSetting>(context);
    absl::c_sort(g.segment_order, [&](uint32_t l, uint32_t r) {
      return one_reader_in_order
               ? version.entries[l]->runs->front().place <
                   version.entries[r]->runs->front().place
               : g.reader[l].LiveDocs() > g.reader[r].LiveDocs();
    });
  }

  const auto where = g.ClaimedWhere();
  const bool constant_count = g.shape == ScanShape::Count &&
                              g.col_filters.empty() && where &&
                              ConstantCount(*where);
  const auto unique = UniqueBound(g, where.get());
  const bool single = unique && *unique <= STANDARD_VECTOR_SIZE;
  if (unique && *unique <= 1) {
    g.in_order = false;
  }
  irs::ColFilterStateCache states;
  irs::ColFilterClassification cls;
  std::vector<duckdb::RowGroupOrderKey> keys;
  if (ordered) {
    keys.reserve(g.segment_order.size());
  }
  g.units.Reserve(g.segment_order.size());
  const auto add = [&](uint32_t seg, UnitRows rows, uint64_t rows_before) {
    const auto& segment = g.segments[seg];
    if (g.units.Add(seg, segment.groups, rows,
                    segment.skips ? live_rgs[seg] : std::span<const uint32_t>{},
                    !segment.split, rows_before) &&
        ordered) {
      keys.push_back(SegmentKey(g, seg));
    }
  };
  const bool by_place =
    version.insertion_order && (g.in_order || g.NumbersRows());
  uint64_t parallel = 0;
  uint64_t rgs = 0;
  uint64_t whole = 0;
  uint64_t whole_docs = 0;
  uint64_t rows = 0;
  for (const auto seg : g.segment_order) {
    auto& segment = g.segments[seg];
    const auto& sub = g.reader[seg];
    const auto rows_before = rows;
    rows += sub.LiveDocs();
    const auto count = segment.groups.Count();
    const bool split =
      g.splittable &&
      (count > 1 || (by_place && version.entries[seg]->runs->size() > 1)) &&
      !(constant_count && !segment.skips && sub.LiveDocs() == sub.Docs());
    SDB_ASSERT(split || !segment.skips || !bind.partitions_to_scan);
    if (split && !ordered && !g.col_filters.empty() && threads > 1) {
      ClassifySegmentColFilters(sub, g, g.col_filters, states, cls);
      if (cls.segment_dead) {
        continue;
      }
    }
    rgs += count;
    segment.split = split;
    segment.planned = true;
    if (count > 1 && split) {
      parallel += live_count(seg);
    } else {
      ++whole;
      whole_docs += sub.Docs();
    }
    if (!by_place) {
      add(seg, {.end = sub.Docs()}, rows_before);
    }
  }
  if (by_place) {
    uint64_t rows_before = 0;
    for (const auto& [seg, run, place] : RunsByPlace(g)) {
      if (g.segments[seg].planned) {
        add(seg, run, rows_before);
      }
      rows_before +=
        run.end - run.begin - DeletedRows(g.reader[seg], run.begin, run.end);
    }
  }
  g.units.KeepLive(std::move(live));
  parallel += std::min(whole, (whole_docs + g.rg_size - 1) / g.rg_size);
  if (g.stats_stage) {
    parallel = std::max<uint64_t>(parallel, g.total_segments);
  }
  if (single) {
    parallel = 1;
  }
  g.shares = threads > 1 && parallel > 1 && !ordered && !g.in_order &&
             g.splittable && bind.IsMatchAll() && !g.remote &&
             !g.NumbersRows() && !g.sampling.do_system_sample &&
             !g.row_limit.IsValid() && !g.distinct_hint &&
             (g.shape == ScanShape::ColScan ||
              (g.shape == ScanShape::Count && !g.col_filters.empty()));
  g.shares_always = g.shares && context.config.verify_parallelism;
  if (g.shares_always) {
    parallel = threads;
  }
  if (g.row_limit.IsValid() && !bind.partitions_to_scan &&
      EveryRowQualifies(g)) {
    parallel = std::min(parallel, WindowsFor(g, g.row_limit.GetIndex()));
  }
  if (g.distinct_hint && g.shape == ScanShape::ColScan &&
      KnowsDifferentRows(g)) {
    const auto full_vectors =
      irs::math::DivCeil64(CountDifferentRows(g), STANDARD_VECTOR_SIZE);
    const auto row_groups_of_vectors =
      irs::math::DivCeil64(rgs * STANDARD_VECTOR_SIZE, g.rg_size);
    parallel =
      std::min(parallel, std::max(full_vectors, row_groups_of_vectors));
  }
  g.workers = static_cast<uint32_t>(std::clamp<uint64_t>(
    std::min(threads, parallel), 1, std::numeric_limits<uint32_t>::max()));
  if (g.sampling.do_system_sample && g.sampling.is_percentage &&
      g.sample_seed.IsValid()) {
    g.workers = 1;
  }
  if (g.distinct_hint) {
    SizeChunks(g);
  }
  g.units.Seal(g.total_segments, g.workers);
  if (ordered) {
    OrderUnits(g, std::move(keys));
  } else if (!g.in_order) {
    g.units.Slice();
  }
  const auto certain =
    ordered || g.in_order
      ? 1.0
      : std::max(static_cast<double>(g.units.Size()) / g.workers, 1.0);
  for (const auto seg : g.segment_order) {
    if (auto& segment = g.segments[seg]; segment.split) {
      segment.folds.emplace(std::min(certain / g.units.Left(seg), 1.0) *
                            live_count(seg) / segment.groups.Count());
    }
  }
  constexpr uint64_t kFoldSharers = 4;
  g.fold_rgs = kFoldSharers * rgs / g.workers;

  if (g.remote && (g.shape == ScanShape::Stream ||
                   (bind.IsMatchAll() && (g.shape == ScanShape::ColScan ||
                                          g.shape == ScanShape::Count)))) {
    PlanReadAhead(g, context);
  }
}

namespace {

void OpenUnit(const ScanGlobalState& g, ScanLocalState& l, uint32_t index,
              uint64_t unit_begin) {
  constexpr auto kStep = ScanUnits::kStep;
  constexpr auto kMostRows = std::numeric_limits<uint16_t>::max() * kStep;
  const auto [begin, end] = l.unit.rows;
  const auto step = (begin - unit_begin) / kStep;
  l.has_unit = true;
  l.batch = ScanUnits::BatchOf(index, step);
  l.rows_end = end;
  l.unread = g.shares && end - unit_begin <= kMostRows
               ? g.units.UnreadOf(l.worker)
               : nullptr;
  if (l.unread) {
    l.unit_begin = unit_begin;
    l.rows_end = std::min(begin + kStep, end);
    l.unread->store(
      {
        .unit = index,
        .begin = static_cast<uint16_t>(step + 1),
        .end =
          static_cast<uint16_t>(irs::math::DivCeil64(end - unit_begin, kStep)),
      },
      std::memory_order_relaxed);
  }
}

void Most(std::atomic<int64_t>& most, int64_t value) {
  auto seen = most.load(std::memory_order_relaxed);
  while (seen < value && !most.compare_exchange_weak(seen, value, std::memory_order_relaxed)) {
  }
}

void CountThread(ScanGlobalState& g, const ScanLocalState& l) {
  auto& c = g.counts;
  c.comers.fetch_add(1, std::memory_order_relaxed);
  if (l.openings == 0) {
    return;
  }
  c.readers.fetch_add(1, std::memory_order_relaxed);
  auto seen = c.first_began.load(std::memory_order_relaxed);
  while (seen > l.began && !c.first_began.compare_exchange_weak(seen, l.began, std::memory_order_relaxed)) {
  }
  Most(c.last_began, l.began);
  Most(c.last_ended, duckdb::TimePoint::Now());
  Most(c.longest_first, l.first_opening);
  c.first_openings.fetch_add(l.first_opening, std::memory_order_relaxed);
  c.opening.fetch_add(l.opening, std::memory_order_relaxed);
  c.openings.fetch_add(l.openings, std::memory_order_relaxed);
}

uint64_t LeastSteps(const ScanGlobalState& g, const ScanLocalState& l) {
  if (g.shares_always) {
    return 1;
  }
  const auto spent = static_cast<double>(duckdb::TimePoint::Now() - l.began);
  const auto rows = ScanCounts::TheRule() == ScanCounts::Rule::First
                      ? static_cast<double>(l.first_opening) / spent * static_cast<double>(l.rows_read)
                      : static_cast<double>(l.opening) / spent *
                    static_cast<double>(l.rows_read / l.openings);
  return static_cast<uint64_t>(rows) / ScanUnits::kStep + 1;
}

bool ClaimPart(ScanGlobalState& g, ScanLocalState& l) {
  constexpr auto kStep = ScanUnits::kStep;
  if (l.opening == 0 && !g.shares_always) {
    return false;
  }
  if (ScanCounts::TheRule() == ScanCounts::Rule::None) {
    return false;
  }
  const auto least = LeastSteps(g, l);
  g.counts.looked.fetch_add(1, std::memory_order_relaxed);
  for (;;) {
    UnreadSteps rest;
    g.counts.passes.fetch_add(1, std::memory_order_relaxed);
    auto* busiest = g.units.Busiest(rest);
    if (rest.Count() < 2 * least) {
      return false;
    }
    const auto run = g.units.RunOf(rest.unit);
    const auto unit = g.units.At(run, rest.unit);
    const auto middle = static_cast<uint16_t>(rest.begin + rest.Count() / 2);
    if (!busiest->compare_exchange_strong(rest, {rest.unit, rest.begin, middle},
                                          std::memory_order_relaxed)) {
      g.counts.lost.fetch_add(1, std::memory_order_relaxed);
      continue;
    }
    g.counts.parts.fetch_add(1, std::memory_order_relaxed);
    g.counts.steps.fetch_add(rest.end - middle, std::memory_order_relaxed);
    const auto [begin, end] = unit.rows;
    l.claimed_run = run;
    l.unit = unit;
    l.unit.part = true;
    l.unit.live = 0;
    l.unit.rows = {
      .begin = begin + middle * kStep,
      .end = std::min(end, begin + rest.end * kStep),
    };
    OpenUnit(g, l, rest.unit, begin);
    return true;
  }
}

}  // namespace

ScanCounts::Rule ScanCounts::TheRule() {
  static const Rule rule = [] {
    std::string side = std::getenv("SDB_OPEN") ?: "";
    if (side.empty()) {
      char path[4096];
      const auto n = readlink("/proc/self/exe", path, sizeof(path));
      side.assign(path, n > 0 ? n : 0);
      side = std::string{"/"} + side;
    }
    return side.find("first") != std::string::npos  ? Rule::First
           : side.find("none") != std::string::npos ? Rule::None
                                                    : Rule::Each;
  }();
  return rule;
}

void ScanCounts::Print() const {
  const char* own = std::getenv("SDB_PARTS_FILE");
  const char* out = std::getenv("PROBE_OUT");
  const std::string file = own ? own : out ? std::string{out} + "/parts.txt" : "";
  if (file.empty()) {
    return;
  }
  if (auto* f = std::fopen(file.c_str(), "a")) {
    constexpr const char* kRules[] = {"each", "first", "none"};
    const auto n = std::max<uint64_t>(readers, 1);
    const auto us = [&](int64_t at) { return (at - made) / 1000; };
    std::fprintf(f, "%s %d comers %lu readers %lu looked %lu passes %lu lost %lu parts %lu steps %lu openings %lu first_began %ld last_began %ld last_ended %ld gone %ld first_opening %ld longest_first %ld opening %ld\n",
                 kRules[static_cast<int>(TheRule())], getpid(), comers.load(), readers.load(), looked.load(), passes.load(), lost.load(), parts.load(), steps.load(), openings.load(),
                 us(first_began), us(last_began), us(last_ended), us(duckdb::TimePoint::Now()), first_openings / static_cast<int64_t>(n) / 1000, longest_first / 1000, opening / static_cast<int64_t>(std::max<uint64_t>(openings, 1)) / 1000);
    std::fclose(f);
  }
}

bool ClaimUnit(ScanGlobalState& g, ScanLocalState& l) {
  l.has_unit = false;
  if (l.units_exhausted) {
    return false;
  }
  if (l.bound_keeper) {
    l.bound_keeper->Tighten();
  }
  auto& claimed = l.claimed;
  if (claimed.next == claimed.end) {
    bool more = false;
    if (g.Ordered()) {
      g.units.Finished(std::exchange(l.finished, 0));
      more = g.units.ClaimOrdered(l.order_cursor, claimed, l.claimed_run,
                                  KeysOfRuns(g), OrderPruned(g, l));
    } else if (g.in_order) {
      g.units.Finished(std::exchange(l.finished, 0));
      more = g.units.ClaimNext(claimed, l.claimed_run);
    } else {
      if (!l.slot) {
        l.slot = g.units.SlotOf(l.worker);
        if (!l.slot) {
          l.slot = &l.private_slot;
        }
      }
      more = g.units.Claim(*l.slot, claimed, l.claimed_run, l.finished);
    }
    if (!more) {
      if (g.shares && ClaimPart(g, l)) {
        return true;
      }
      if (g.shares) {
        CountThread(g, l);
      }
      l.units_exhausted = true;
      return false;
    }
  }
  const auto unit = claimed.next++;
  l.unit = g.units.At(l.claimed_run, unit);
  l.rg_units += l.unit.live;
  OpenUnit(g, l, unit, l.unit.rows.begin);
  return true;
}

namespace {

bool MultiColumnDead(duckdb::ClientContext& context, RowGroupChecks& checks,
                     uint64_t begin, uint64_t end) {
  SDB_ASSERT(begin < end);
  for (auto& check : checks.multi) {
    for (size_t r = 0; r != check.readers.size(); ++r) {
      const auto* reader = check.readers[r];
      auto& stats = check.stats[r];
      irs::BlockWindow window;
      for (auto row = begin; row < end; row = window.end) {
        window = reader->Locate(row, window);
        const auto& block = reader->DataBlocks()[window.block].statistics;
        if (row == begin) {
          stats.Copy(block);
        } else {
          stats.Merge(block);
        }
      }
    }
    if (irs::ZoneDead(duckdb::ExpressionFilter::CheckExpressionStatistics(
          context, *check.filter->expr, check.stats))) {
      return true;
    }
  }
  return false;
}

bool RowGroupDead(RowGroupCheck& check, uint64_t begin, uint64_t end) {
  for (auto row = begin; row < end; row = check.window.end) {
    check.window = check.reader->Locate(row, check.window);
    if (!irs::ZoneDead(check.filter->CheckStatistics(
          check.reader->DataBlocks()[check.window.block].statistics,
          *check.state))) {
      return false;
    }
  }
  return true;
}

bool UnitLive(ScanGlobalState& g, ScanLocalState& l) {
  const auto& unit = l.unit;
  if (unit.whole) {
    return true;
  }
  if (l.checked_seg != unit.seg) {
    l.checked_seg = unit.seg;
    l.rg_checks.Clear();
    BuildRowGroupChecks(g, g.reader[unit.seg], l.seg_cls.active,
                        *g.client_context, l.filter_states, l.rg_checks);
  }
  if (l.rg_checks.Empty()) {
    return true;
  }
  SDB_ASSERT(unit.rg_end == unit.rg_begin + 1);
  if (RowGroupLive(*g.client_context, l.rg_checks, unit.rows.begin,
                   unit.rows.end)) {
    return true;
  }
  l.rg_units -= unit.live;
  return false;
}

}  // namespace

void BuildRowGroupChecks(const ScanGlobalState& g,
                         const irs::SegmentView& col_reader,
                         std::span<const irs::ColFilterSpec> active,
                         duckdb::ClientContext& context,
                         irs::ColFilterStateCache& states,
                         RowGroupChecks& checks) {
  for (const auto& spec : active) {
    if (spec.is_score || spec.row_gather || !spec.row_fields.empty()) {
      continue;
    }
    const auto* column = col_reader.Column(spec.field);
    if (!column) {
      continue;
    }
    const auto* reader = irs::FilteredColumn(*column, spec);
    if (!reader || reader->Type().IsNested()) {
      continue;
    }
    checks.columns.push_back({
      .reader = reader,
      .filter = &irs::utils::downCast<duckdb::ExpressionFilter>(*spec.filter),
      .state = &states.State(context, *spec.filter),
      .window = {},
    });
  }
  BuildMultiColumnChecks(g, col_reader, checks.multi);
}

void BuildMultiColumnChecks(const ScanGlobalState& g,
                            const irs::SegmentView& col_reader,
                            std::vector<MultiColumnCheck>& checks) {
  if (!g.pushed_filters) {
    return;
  }
  const auto& bind = g.Bind();
  for (const auto& filter : g.pushed_filters->GetMultiColumnFilters()) {
    const auto& expression =
      irs::utils::downCast<duckdb::ExpressionFilter>(*filter);
    MultiColumnCheck check{.filter = &expression};
    for (const auto projection : expression.column_indexes) {
      const auto proj = projection.GetIndex();
      const auto bind_col = proj < g.projected_columns.size()
                              ? g.projected_columns[proj]
                              : duckdb::DConstants::INVALID_INDEX;
      const auto* column = bind_col == duckdb::DConstants::INVALID_INDEX
                             ? nullptr
                             : col_reader.Column(bind.columns.ids[bind_col]);
      if (!column || column->Type().IsNested() ||
          column->Type() != g.projected_types[proj]) {
        check.readers.clear();
        break;
      }
      check.readers.push_back(column);
    }
    if (check.readers.size() == expression.column_indexes.size()) {
      check.stats.reserve(check.readers.size());
      for (const auto* reader : check.readers) {
        check.stats.push_back(
          duckdb::BaseStatistics::CreateEmpty(reader->Type()));
      }
      checks.push_back(std::move(check));
    }
  }
}

bool RowGroupLive(duckdb::ClientContext& context, RowGroupChecks& checks,
                  uint64_t begin, uint64_t end) {
  return absl::c_none_of(std::span<RowGroupCheck>{checks.columns},
                         [&](RowGroupCheck& check) {
                           return RowGroupDead(check, begin, end);
                         }) &&
         !MultiColumnDead(context, checks, begin, end);
}

bool NextLiveUnit(ScanGlobalState& g, ScanLocalState& l) {
  while (ClaimUnit(g, l)) {
    l.Classify(g, l.unit.seg);
    if (!l.seg_cls.segment_dead && UnitLive(g, l)) {
      if (l.unread) {
        l.opened = duckdb::TimePoint::Now();
        if (l.began == 0) {
          l.began = l.opened;
        }
        l.rows_read += l.rows_end - l.unit.rows.begin;
      }
      if (!g.ahead_fields.empty() || !g.ahead_projections.empty()) {
        StartReadAhead(g, l);
      }
      return true;
    }
    FinishUnit(g, l);
  }
  return false;
}

bool MoreRows(const ScanGlobalState& g, ScanLocalState& l) {
  constexpr uint32_t kPartsOfRest = 8;
  if (!l.unread) {
    return false;
  }
  if (l.opened != 0) {
    l.opening += duckdb::TimePoint::Now() - std::exchange(l.opened, 0);
    if (++l.openings == 1) {
      l.first_opening = l.opening;
    }
  }
  auto rest = l.unread->load(std::memory_order_relaxed);
  uint16_t end = 0;
  do {
    if (rest.Count() == 0) {
      return false;
    }
    const auto parts = g.shares_always ? rest.Count() : kPartsOfRest;
    end =
      static_cast<uint16_t>(rest.begin + std::max(rest.Count() / parts, 1U));
  } while (!l.unread->compare_exchange_weak(rest, {rest.unit, end, rest.end},
                                            std::memory_order_relaxed));
  const auto rows_end =
    std::min(l.unit_begin + end * ScanUnits::kStep, l.unit.rows.end);
  l.rows_read += rows_end - std::exchange(l.rows_end, rows_end);
  return true;
}

UnitRows AllRows(ScanLocalState& l) {
  auto rows = l.unit.rows;
  if (l.unread) {
    const auto rest = l.unread->exchange({}, std::memory_order_relaxed);
    rows.end = std::min(rows.end, l.unit_begin + rest.end * ScanUnits::kStep);
  }
  return rows;
}

bool FinishUnit(ScanGlobalState& g, ScanLocalState& l) {
  SDB_ASSERT(l.has_unit);
  l.has_unit = false;
  if (l.unread) {
    l.unread->store({}, std::memory_order_relaxed);
  }
  if (l.unit.part) {
    return false;
  }
  ++l.finished;
  if (!g.units.Finish(l.unit)) {
    return false;
  }
  if (auto& folds = g.segments[l.unit.seg].folds) {
    folds->Clear();
  }
  return true;
}

}  // namespace sdb::connector
