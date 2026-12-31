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

#include "server/storage/full_scanner.hpp"

#include <absl/algorithm/container.h>

#include <cstring>
#include <functional>
#include <limits>

#include "iresearch/formats/column/patch.hpp"
#include "iresearch/formats/column/run_window.hpp"
#include "iresearch/index/docs_mask/docs_mask.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/meta/type_limits.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "server/function/scalar/tablefilter/filters.hpp"
#include "server/planner/filter/expression_filter.hpp"

namespace sdb::connector {
namespace {

constexpr size_t kNotLoaded = std::numeric_limits<size_t>::max();

}  // namespace

class FullScanner::Distinct {
 public:
  static std::unique_ptr<Distinct> TryCreate(
    const irs::SegmentView& segment,
    std::span<const irs::ColumnstoreProjection> projections,
    std::vector<irs::codecs::CodesPlace>& unread_codes,
    irs::ColFilterChain& filters, irs::ReadContext& ctx, MaskPause pause) {
    unread_codes.resize(projections.size());
    std::vector<Returned> returned;
    returned.reserve(projections.size());
    for (size_t i = 0; i != projections.size(); ++i) {
      const auto& projection = projections[i];
      const auto* reader =
        segment.Column(static_cast<irs::field_id>(projection.column_id));
      if (!reader) {
        continue;
      }
      const irs::ColumnPatch* patch = nullptr;
      if (reader->Patched()) {
        patch =
          irs::utils::downCast<irs::PatchedColumnReader>(*reader).Patch().get();
        reader = reader->PatchBase();
      }
      const auto type = reader->Type().InternalType();
      if (projection.IsExtract() || reader->DataBlocks().empty() ||
          !(duckdb::TypeIsConstantSize(type) ||
            type == duckdb::PhysicalType::VARCHAR)) {
        return nullptr;
      }
      returned.push_back({
        .reader = reader,
        .patch = patch,
        .slot = projection.output_slot,
        .output = projection.output,
        .distinct = {.unread_codes = &unread_codes[i]},
      });
    }
    std::unique_ptr<Distinct> distinct{new Distinct{filters, ctx}};
    distinct->_deleted = segment.Deleted();
    distinct->_returned = std::move(returned);
    distinct->_pause = pause;
    return distinct;
  }

  uint64_t ResumesAt() const noexcept { return _resume_at; }
  MaskPause Pause() const noexcept { return _pause; }

  std::optional<irs::codecs::DistinctScan> Scan(
    uint64_t row, uint64_t end, duckdb::idx_t most, duckdb::DataChunk& output,
    absl::FunctionRef<void()> read_ahead) {
    LocateFilters(end);
    if (row < _blocks_begin || row >= _blocks_end) {
      LocateReturned(row);
    }
    end = std::min(end, _blocks_end);
    const bool goes_on = _join && row < _join->live_end;
    const bool lists = !goes_on && GivesList();
    const bool by_mask = _by_mask && row >= _pause.end;
    if (!lists && !by_mask) {
      WaitUntil(end);
      return std::nullopt;
    }
    if (!_returned.empty() && !_returned.front().state) {
      OpenReturned();
    }
    if (goes_on) {
      end = std::min(end, _join->live_end);
    } else if (!StopAtUpdatedRow(row, end)) {
      return std::nullopt;
    }
    std::optional<irs::codecs::DistinctScan> scanned;
    if (lists) {
      scanned = ScanValues(row, end, most, output, read_ahead);
    }
    if (!scanned && by_mask) {
      scanned = ScanWindows(row, end, most, output, read_ahead);
      if (row + scanned->rows < _pause.end) {
        WaitUntil(_blocks_end);
      }
    }
    if (!scanned) {
      WaitUntil(end);
      return std::nullopt;
    }
    for (auto& column : _returned) {
      if (column.constant && scanned->values != 0) {
        auto& out = output.data[column.slot];
        column.reader->DistinctValues(*column.state, row, row + 1, 1, nullptr,
                                      out);
        out.SetVectorType(duckdb::VectorType::CONSTANT_VECTOR);
      }
    }
    return scanned;
  }

 private:
  static constexpr auto kBits = irs::BitsRequired<uint64_t>();
  static constexpr size_t kDeadWords = 16;

  struct Returned {
    const irs::ColumnReader* reader;
    const irs::ColumnPatch* patch;
    duckdb::idx_t slot;
    irs::ScanColumn output;
    irs::DistinctState distinct;
    irs::BlockWindow window{};
    std::optional<irs::ColumnReader::ScanState> state;
    bool constant = false;
    uint64_t one_run_end = 0;
  };

  struct Join {
    irs::RunWindow window;
    irs::RunWork work;
    irs::WindowBits live;
    uint64_t live_begin = 0;
    uint64_t live_end = 0;
    Returned* filtered = nullptr;
    const irs::ColFilterChain::Col* filter = nullptr;
    uint64_t filtered_end = 0;
    uint64_t stretch_end = 0;
  };

  Distinct(irs::ColFilterChain& filters, irs::ReadContext& ctx)
    : _filters{filters}, _ctx{ctx} {}

  uint64_t DeletedIn(uint64_t begin, uint64_t end) const noexcept {
    return _deleted ? _deleted->CountInRange(begin, end) : 0;
  }

  void LocateFilters(uint64_t& end) {
    _active = 0;
    _can_throw = false;
    _filtered = nullptr;
    for (const auto& filter : _filters.Cols()) {
      if (!filter.nested) {
        end = std::min<uint64_t>(end, filter.checked.end);
      }
      if (filter.verdict == duckdb::FilterPropagateResult::FILTER_ALWAYS_TRUE) {
        continue;
      }
      ++_active;
      _can_throw |= filter.column_state->can_throw;
      for (auto& column : _returned) {
        if (absl::c_linear_search(filter.output_slots, column.slot)) {
          _filtered = &column;
          _filter = &filter;
        }
      }
    }
  }

  void LocateReturned(uint64_t row) {
    _blocks_begin = 0;
    _blocks_end = std::numeric_limits<uint64_t>::max();
    _changing.clear();
    _by_mask = true;
    for (auto& column : _returned) {
      const auto window = column.reader->Locate(row, column.window);
      column.window = window;
      _blocks_begin = std::max(_blocks_begin, window.begin);
      _blocks_end = std::min(_blocks_end, window.end);
      column.constant = column.reader->HoldsOneValue(window.block);
      if (!column.constant) {
        _changing.push_back(&column);
        _by_mask &= column.reader->SelectsByMask(window.block, column.output);
      }
    }
    _has_deleted = DeletedIn(_blocks_begin, _blocks_end) != 0;
  }

  bool FiltersValues() const {
    if (!_filtered || _filtered->constant) {
      return false;
    }
    const auto& block =
      _filtered->reader->DataBlocks()[_filtered->window.block];
    return !_can_throw || (_active == 1 && !_has_deleted && !_filtered->patch &&
                           !block.statistics.CanHaveNull());
  }

  bool GivesList() const {
    if (_changing.empty()) {
      return _active == 0;
    }
    const auto& column = *_changing.front();
    return _changing.size() == 1 && !_has_deleted &&
           column.reader->ListsValues(column.window.block, column.output) &&
           (_active == 0 ||
            (_active == 1 && _filtered == &column && FiltersValues()));
  }

  void OpenReturned() {
    for (auto& column : _returned) {
      auto& state = column.state.emplace(column.reader->InitScan(_ctx));
      state.column = column.output;
      state.distinct = &column.distinct;
    }
  }

  bool StopAtUpdatedRow(uint64_t row, uint64_t& end) {
    for (const auto& column : _returned) {
      if (!column.patch) {
        continue;
      }
      auto next = row;
      while (column.patch->Overlaps(
        next, std::min(next + STANDARD_VECTOR_SIZE, end))) {
        next += STANDARD_VECTOR_SIZE;
      }
      if (next != row) {
        _resume_at = next;
        return false;
      }
      end = column.patch->NextRow(row, end);
    }
    return true;
  }

  std::optional<irs::codecs::DistinctScan> ScanValues(
    uint64_t row, uint64_t end, duckdb::idx_t most, duckdb::DataChunk& output,
    absl::FunctionRef<void()> read_ahead) {
    if (_changing.empty()) {
      return irs::codecs::DistinctScan{
        .values = DeletedIn(row, end) != end - row,
        .rows = end - row,
      };
    }
    read_ahead();
    auto& column = *_changing.front();
    return column.reader->DistinctValues(
      *column.state, row, end, most,
      _active != 0 ? _filter->column_state : nullptr, output.data[column.slot]);
  }

  irs::codecs::DistinctScan ScanWindows(uint64_t row, uint64_t end,
                                        duckdb::idx_t most,
                                        duckdb::DataChunk& output,
                                        absl::FunctionRef<void()> read_ahead) {
    if (!_join) {
      _join = std::make_unique<Join>();
    }
    auto& window = _join->window;
    irs::codecs::DistinctScan scanned;
    for (auto at = row;
         at < end && at >= _pause.end && scanned.values < most;) {
      if (at != window.Row()) {
        if (const auto next = OpenWindow(at, end, most); next != at) {
          at = next;
          JudgeWork(at);
          scanned.rows = at - row;
          continue;
        }
      }
      if (!window.IsGiven()) {
        if (!window.Take(STANDARD_VECTOR_SIZE - scanned.values)) {
          break;
        }
        read_ahead();
        for (auto* column : _changing) {
          const auto run_end = column->reader->SelectMask(
            *column->state, window, output.data[column->slot], scanned.values);
          column->one_run_end =
            scanned.values == 0 || column->one_run_end == run_end ? run_end : 0;
        }
        scanned.values += window.Count();
        if (!window.IsGiven()) {
          break;
        }
      }
      at = window.Next();
      JudgeWork(at);
      scanned.rows = at - row;
    }
    for (const auto* column : _changing) {
      if (scanned.values != 0 && column->one_run_end != 0) {
        output.data[column->slot].SetVectorType(
          duckdb::VectorType::CONSTANT_VECTOR);
      }
    }
    return scanned;
  }

  void WaitUntil(uint64_t row) {
    _resume_at = _by_mask ? std::min(row, _pause.end) : row;
  }

  void JudgeWork(uint64_t row) {
    auto& work = _join->work;
    if (row < _join->live_end || work.rows == 0) {
      return;
    }
    const bool paid = std::exchange(_runs_pay, work.Pays());
    if (!_runs_pay) {
      _pause.end = row + _pause.length;
      _pause.length = 2 * _pause.length + work.rows;
    } else if (work.live == work.rows) {
      _pause.length = 0;
    } else if (paid) {
      _pause.length /= 2;
    }
    work = {};
  }

  uint64_t OpenWindow(uint64_t row, uint64_t end, duckdb::idx_t most) {
    auto& window = _join->window;
    const auto rows = _runs_pay ? 8 * most : STANDARD_VECTOR_SIZE;
    uint64_t* live = nullptr;
    if (_has_deleted || _active != 0) {
      if (row >= _join->live_end) {
        FindLiveRows(row, end, rows);
      }
      live = _join->live.data() + (row - _join->live_begin) / kBits;
    }
    window.Open(row, end, rows);
    if (live) {
      window.CutAt(_join->live_end);
      auto dead_until = row;
      if (_join->filter && row >= _join->filtered_end) {
        auto& column = *_join->filtered;
        const auto masked = column.reader->FilterMask(
          *column.state, row, row % kBits,
          static_cast<uint32_t>(window.End() - window.Begin()), live,
          *_join->filter->column_state);
        SDB_ASSERT(masked.known_until > row);
        _join->filtered_end = masked.known_until;
        dead_until = std::min(end, masked.same_until);
      }
      if (_join->filter) {
        window.CutAt(_join->filtered_end);
      }
      if (row >= _join->stretch_end) {
        const auto first =
          window.Begin() + irs::NextSetBit(live, row % kBits, window.Words());
        if (first >= window.End()) {
          return std::max(window.End(), dead_until);
        }
        if (first - row >= kBits) {
          return first;
        }
        size_t words = 1;
        for (size_t word = 1;
             word < window.Words() && word < words + kDeadWords; ++word) {
          if (live[word] != 0) {
            words = word + 1;
          }
        }
        window.CutAt(window.Begin() + words * kBits -
                     std::countl_zero(live[words - 1]));
        _join->stretch_end = window.End();
      }
      window.CutAt(_join->stretch_end);
    }
    for (auto* column : _changing) {
      column->reader->MarkChanges(*column->state, window);
    }
    window.Keep(live, _join->work);
    return row;
  }

  void FindLiveRows(uint64_t row, uint64_t end, uint64_t rows) {
    auto& live = _join->live;
    const auto begin = row - row % kBits;
    const bool follows =
      row == _join->window.Next() && begin >= _join->live_end;
    end = std::min(end, begin + std::clamp<uint64_t>(rows, STANDARD_VECTOR_SIZE,
                                                     irs::kWindowRows));
    _join->live_begin = begin;
    _join->live_end = end;
    _join->work = {.rows = end - row};
    if (_has_deleted) {
      live.fill(0);
      _deleted->Words(begin / kBits, live);
      absl::c_transform(live, live.begin(), std::bit_not{});
    } else {
      live.fill(~uint64_t{0});
    }
    if (!follows) {
      live[0] &= irs::HeadMask(row - begin);
    }
    const auto words = irs::math::DivCeil64(end - begin, kBits);
    live[words - 1] &= irs::TailMask(end - begin);
    _join->filtered = _filtered;
    _join->filter = FiltersValues() ? _filter : nullptr;
    if (_active > size_t{_join->filter != nullptr}) {
      _filters.FilterMask(begin, live.data(), live.data(), words,
                          _join->filter);
    }
  }

  irs::ColFilterChain& _filters;
  irs::ReadContext& _ctx;
  const irs::DocumentMask* _deleted = nullptr;
  std::vector<Returned> _returned;
  std::vector<Returned*> _changing;
  Returned* _filtered = nullptr;
  const irs::ColFilterChain::Col* _filter = nullptr;
  size_t _active = 0;
  bool _can_throw = false;
  bool _by_mask = false;
  bool _has_deleted = false;
  uint64_t _blocks_begin = 0;
  uint64_t _blocks_end = 0;
  std::unique_ptr<Join> _join;
  uint64_t _resume_at = 0;
  MaskPause _pause;
  bool _runs_pay = false;
};

FullScanner::~FullScanner() = default;

MaskPause FullScanner::PauseFrom(uint64_t row) const noexcept {
  if (!_distinct) {
    return {};
  }
  auto pause = _distinct->Pause();
  pause.end = row + std::max(pause.end, _scanned_end) - _scanned_end;
  return pause;
}

FullScanner::FullScanner(
  const irs::SegmentView& segment,
  std::span<const irs::ColumnstoreProjection> projections,
  std::span<const irs::ColFilterSpec> filters,
  std::span<const MultiColumnCheck> multi, duckdb::ClientContext* context,
  irs::ColFilterStateCache& states, bool share_payloads, double read_share,
  std::vector<irs::codecs::CodesPlace>* unread_codes, MaskPause pause)
  : _ctx{std::make_shared<irs::ReadContext>(segment.Base().Reader())},
    _context{context} {
  _sel_data = std::make_shared<duckdb::SelectionData>(STANDARD_VECTOR_SIZE);
  _sel.Initialize(_sel_data);
  _multi.reserve(multi.size());
  for (const auto& check : multi) {
    auto& filter = _multi.emplace_back(MultiFilter{
      .filter = check.filter,
      .readers = check.readers,
      .windows = std::vector<irs::BlockWindow>(check.readers.size()),
      .loaded = std::vector<size_t>(check.readers.size(), kNotLoaded),
    });
    filter.stats.reserve(check.readers.size());
    for (const auto* reader : check.readers) {
      filter.stats.push_back(
        duckdb::BaseStatistics::CreateEmpty(reader->Type()));
    }
  }

  // `.col` filters (the score is computed, not stored -- never a bulk filter).
  _filters.Bind(segment, *_ctx, filters, *context, states);

  _bound.reserve(projections.size());
  for (const auto& projection : projections) {
    const auto* column_reader =
      segment.Column(static_cast<irs::field_id>(projection.column_id));
    if (!column_reader) {
      _absent.push_back(projection.output_slot);
      continue;
    }
    // A projected column that is also a filter column materializes as part of
    // its filter step (decode once into this slot, then Slice) -- record the
    // slot on the filter and don't scan it again below.
    if (!projection.IsExtract() &&
        _filters.AttachOutputSlot(
          static_cast<irs::field_id>(projection.column_id),
          projection.output_slot, projection.output)) {
      continue;
    }
    auto& b = _bound.emplace_back();
    b.reader = column_reader;
    b.output_slot = projection.output_slot;
    if (projection.IsExtract()) {
      b.extract = std::make_unique<irs::ExtractBinding>();
      b.extract->Bind(*column_reader, *_ctx, projection.extract_path,
                      projection.extract_scan_type, context);
      continue;
    }
    const auto type_id = column_reader->Type().id();
    b.is_list_like = type_id == duckdb::LogicalTypeId::LIST ||
                     type_id == duckdb::LogicalTypeId::MAP;
    b.state = std::make_unique<irs::ColumnReader::ScanState>(
      share_payloads ? column_reader->InitScan(_ctx)
                     : column_reader->InitScan(*_ctx));
    b.state->column = projection.output;
    b.state->read_share = read_share;
  }

  _filters.FinishBind();
  if (unread_codes) {
    _distinct = Distinct::TryCreate(segment, projections, *unread_codes,
                                    _filters, *_ctx, pause);
    if (_distinct) {
      _distinct_from = 0;
    }
  }
}

duckdb::idx_t FullScanner::Filter(uint64_t start_row, duckdb::idx_t count,
                                  duckdb::DataChunk& output,
                                  const duckdb::SelectionVector* live,
                                  duckdb::idx_t live_count) {
  _selection = nullptr;
  if (count == 0) {
    return 0;
  }
  _scanned_end = std::max<uint64_t>(_scanned_end, start_row + count);
  SDB_IF_FAILURE("SearchIncludeFetchFault") {
    THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
  }

  if (live) {
    if (live_count == 0) {
      return 0;
    }
    if (live_count == count) {
      live = nullptr;
    }
  }
  if (_filters.Empty()) {
    _selection = live;
    return live ? live_count : count;
  }

  duckdb::idx_t survivors = live ? live_count : count;
  _sel.Initialize(_sel_data);
  if (live) {
    std::memcpy(_sel.data(), live->data(), survivors * sizeof(duckdb::sel_t));
  }
  survivors = _filters.FilterWindow(start_row, count, _sel, survivors, &output);
  if (survivors == 0) {
    return 0;
  }
  _filters.FinishOutputs(start_row, count, _sel, survivors, output);
  _selection = survivors == count ? nullptr : &_sel;
  return survivors;
}

void FullScanner::Project(uint64_t start_row, duckdb::idx_t count,
                          duckdb::idx_t survivors, duckdb::DataChunk& output) {
  SDB_ASSERT(survivors != 0);
  if (!_selection) {
    SDB_ASSERT(survivors == count);
    for (auto& b : _bound) {
      auto& out = output.data[b.output_slot];
      if (b.extract) {
        b.extract->MaterializeContiguous(start_row, count, out);
        continue;
      }
      if (b.is_list_like) {
        duckdb::ListVector::SetListSize(out, 0);
      }
      const auto cursor = b.reader->GatherCursor(*b.state);
      if (cursor != start_row) {
        SDB_ASSERT(cursor <= start_row);
        b.reader->Skip(*b.state, start_row - cursor);
      }
      SDB_ASSERT(
        duckdb::FlatVector::Validity(out).CheckAllValid(count, 0),
        "columnstore Scan requires an all-valid target; validity codec "
        "AND-combines into out_vec");
      b.reader->Scan(*b.state, out, count);
    }
    FillAbsent(output);
    return;
  }
  for (auto& b : _bound) {
    auto& out = output.data[b.output_slot];
    if (b.extract) {
      if (survivors == count) {
        b.extract->MaterializeContiguous(start_row, count, out);
      } else {
        b.extract->MaterializeSelected(start_row, *_selection, survivors, out);
      }
      continue;
    }
    if (b.is_list_like) {
      duckdb::ListVector::SetListSize(out, 0);
    }
    b.reader->GatherDense(*b.state, start_row, *_selection, survivors, count,
                          out);
  }
  FillAbsent(output);
}

std::optional<irs::codecs::DistinctScan> FullScanner::ScanDistinct(
  uint64_t row, uint64_t end, duckdb::idx_t most, duckdb::DataChunk& output,
  absl::FunctionRef<void()> read_ahead) {
  SDB_ASSERT(DistinctIsDue(row));
  const auto scanned = _distinct->Scan(row, end, most, output, read_ahead);
  _distinct_from = _distinct->ResumesAt();
  if (scanned) {
    _scanned_end = std::max(_scanned_end, row + scanned->rows);
  }
  if (scanned && scanned->values != 0) {
    FillAbsent(output);
  }
  return scanned;
}

uint64_t FullScanner::MultiDeadUntil(uint64_t row) {
  uint64_t dead_end = 0;
  for (auto& multi : _multi) {
    if (multi.live_begin <= row && row < multi.live_end) {
      continue;
    }
    auto end = std::numeric_limits<uint64_t>::max();
    const bool covered =
      absl::c_all_of(multi.readers, [&](const irs::ColumnReader* reader) {
        return row < reader->RowCount();
      });
    if (!covered) {
      continue;
    }
    for (size_t i = 0; i != multi.readers.size(); ++i) {
      const auto* reader = multi.readers[i];
      auto& window = multi.windows[i];
      window = reader->Locate(row, window);
      end = std::min<uint64_t>(end, window.end);
      if (multi.loaded[i] != window.block) {
        multi.stats[i].Copy(reader->DataBlocks()[window.block].statistics);
        multi.loaded[i] = window.block;
      }
    }
    if (irs::ZoneDead(duckdb::ExpressionFilter::CheckExpressionStatistics(
          *_context, *multi.filter->expr, multi.stats))) {
      dead_end = std::max(dead_end, end);
    } else {
      multi.live_begin = row;
      multi.live_end = end;
    }
  }
  return dead_end;
}

void FullScanner::FillAbsent(duckdb::DataChunk& output) const {
  for (const auto slot : _absent) {
    auto& out = output.data[slot];
    out.SetVectorType(duckdb::VectorType::CONSTANT_VECTOR);
    duckdb::ConstantVector::SetNull(out, true);
  }
}

duckdb::idx_t FullScanner::Scan(uint64_t start_row, duckdb::idx_t count,
                                duckdb::DataChunk& output,
                                const duckdb::SelectionVector* live,
                                duckdb::idx_t live_count) {
  const auto survivors = Filter(start_row, count, output, live, live_count);
  if (survivors != 0) {
    Project(start_row, count, survivors, output);
  }
  return survivors;
}

void ScanLiveRows(duckdb::ClientContext& context,
                  const irs::SegmentView& segment, uint64_t begin, uint64_t end,
                  std::span<const irs::ColumnstoreProjection> projections,
                  irs::ColFilterStateCache& filter_states,
                  duckdb::SelectionVector& live, duckdb::DataChunk& chunk,
                  absl::FunctionRef<bool(duckdb::DataChunk&, uint64_t,
                                         std::span<const duckdb::sel_t>)>
                    visit) {
  SDB_ASSERT(begin <= end && end <= segment.Docs());
  FullScanner scanner{segment,  projections,   {},   {},
                      &context, filter_states, false};
  const bool has_mask = static_cast<bool>(segment.Deleted());
  auto mask = irs::MakeGenericDocsMask(segment.Deleted());
  for (uint64_t row = begin; row < end; row += STANDARD_VECTOR_SIZE) {
    const auto take = std::min<uint64_t>(STANDARD_VECTOR_SIZE, end - row);
    chunk.Reset();
    const auto produced = scanner.Scan(row, take, chunk);
    SDB_ASSERT(produced == take, "unfiltered scan produced fewer rows");
    chunk.SetChildCardinality(produced);
    std::span<const duckdb::sel_t> kept;
    if (has_mask) {
      const duckdb::idx_t keep = mask.FillLive(row, produced, live.data());
      if (keep == 0) {
        continue;
      }
      if (keep != produced) {
        chunk.Slice(live, keep);
        kept = {live.data(), keep};
      }
    }
    if (!visit(chunk, row, kept)) {
      return;
    }
  }
}

}  // namespace sdb::connector
