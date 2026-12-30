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

#include "server/execution/sort/row_merge.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/optimization.h>
#include <absl/cleanup/cleanup.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <iterator>
#include <numeric>
#include <span>
#include <utility>

#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/parallel/destroy_task.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/math/arithmetic.hpp"
#include "iresearch/utils/math/lower_bound.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/sort/select.hpp"

namespace irs {
namespace {

void PrefetchBlock(const void* begin, size_t bytes, size_t step) {
  const auto* const from = static_cast<const char*>(begin);
  for (size_t at = 0; at < bytes; at += step) {
    __builtin_prefetch(from + at);
  }
  __builtin_prefetch(from + bytes - 1);
}

}  // namespace

std::vector<KeyRange> RangesOf(size_t keys, const SortedPieces& pieces,
                               const SpilledRuns& runs) {
  std::vector<KeyRange> ranges(keys);
  const auto add = [&](const std::vector<KeyRange>& more) {
    for (size_t key = 0; key < keys; ++key) {
      ranges[key].Add(more[key]);
    }
  };
  for (const SortedPiece& piece : pieces) {
    add(piece.ranges);
  }
  for (const SpilledRun& run : runs) {
    add(run.ranges);
  }
  return ranges;
}

size_t RoundRowsOf(size_t row_bytes, size_t inputs, size_t threads) {
  return ordering::RoundRows(inputs, row_bytes + 2 * sizeof(ordering::WordRow),
                             CachedBytes(threads));
}

RowMerge::RowMerge(duckdb::ClientContext& context, const RowFormat& format,
                   SortedPieces pieces, SpilledRuns runs, MergeParts parts)
  : _context{context},
    _allocator{context.memory->sort_allocator},
    _format{format},
    _threads{duckdb::TaskScheduler::QueryThreads(context)},
    _pieces{std::move(pieces)},
    _runs{std::move(runs)},
    _ranges{RangesOf(format.Columns().Keys().size(), _pieces, _runs)},
    _plan{format.PlanFor(_ranges)},
    _exact_rows{parts.exact_rows},
    _batch_rows{parts.batch_rows},
    _range{parts.range},
    _finished{FreesFinishedRows() ? std::make_unique<Finished>() : nullptr} {
  size_t bytes = 0;
  for (const SortedPiece& piece : _pieces) {
    _rows += piece.size;
    bytes += piece.size * _format.Width();
  }
  for (const SpilledRun& run : _runs) {
    _rows += run.size;
    bytes += run.bytes;
  }
  _row_bytes = math::DivCeil64(bytes, _rows);
  _pages_start_alike = HasPagesThatStartAlike();
  _holds_words = absl::c_any_of(
    _pieces, [&](const SortedPiece& piece) { return HoldsWords(piece); });
  _range.end = std::min(_range.end, _rows);
  SDB_ASSERT(_range.begin < _range.end);
  if (_range.begin != 0) {
    HeldPages pages{_context, _allocator, _format};
    _first =
      std::make_shared<const Edge>(ExactEdge(_range.begin, nullptr, pages));
  }
  if (_range.end != _rows) {
    HeldPages pages{_context, _allocator, _format};
    _last =
      std::make_shared<const Edge>(ExactEdge(_range.end, _first.get(), pages));
  }
  if (_exact_rows == 0 && _pages_start_alike) {
    _exact_rows = math::DivCeil64(Rows(), std::min(parts.count, _threads));
    _batch_rows = _exact_rows;
  }
  if (_exact_rows != 0) {
    _parts = math::DivCeil64(Rows(), _exact_rows);
    _edges = std::make_unique<SharedEdge[]>(_parts - 1);
  } else {
    SplitInto(parts.count);
  }
}

RowMerge::~RowMerge() {
  constexpr size_t kFewPieces = 64;
  constexpr size_t kFewBytes = size_t{1} << 26;
  const auto is_large = [&] {
    size_t bytes = 0;
    return absl::c_any_of(_pieces, [&](const SortedPiece& piece) {
      return (bytes += piece.Bytes()) > kFewBytes;
    });
  };
  if (_pieces.size() > kFewPieces || (_pieces.size() > 1 && is_large())) {
    duckdb::ParallelDestroyTask<SortedPieces>::Schedule(
      irs::Runtime::Get().Scheduler(), _pieces.begin(), _pieces.end(),
      _threads);
  }
}

void RowMerge::SplitInto(size_t parts) {
  constexpr size_t kSamplesPerPart = 8;
  SDB_ASSERT(_exact_rows == 0);
  _borders.clear();
  if (parts > 1) {
    Slices read = AllRows();
    for (Slice& slice : read) {
      slice.begin = _first ? _first->rows[slice.input] : slice.begin;
      slice.end = _last ? _last->rows[slice.input] : slice.end;
    }
    const size_t step = Rows() / (parts * kSamplesPerPart);
    auto samples = SampleRows(read, std::max<size_t>(step, 1));
    _borders = ordering::ChooseBorders(std::span{samples}, parts,
                                       _plan.SortKeys().LessFrom(0));
  }
  _parts = _borders.size() + 1;
  _edges = std::make_unique<SharedEdge[]>(_parts - 1);
}

template<typename Row, typename ItemOf>
void RowMerge::LoadKeys(std::span<Row> rows, ItemOf item_of) const {
  ScratchVector<Item> items(rows.size());
  for (size_t i = 0; i < rows.size(); ++i) {
    items[i] = item_of(rows[i]);
  }
  _plan.SortKeys().Load(items.data(), items.size(), 0);
  for (size_t i = 0; i < rows.size(); ++i) {
    item_of(rows[i]) = items[i];
  }
}

bool RowMerge::HoldsWords(const SortedPiece& piece) const {
  return piece.words &&
         (_plan.StartsPacked() ||
          piece.ranges[_plan.StartText().key].shared.bytes.size() ==
            _plan.SharedStart());
}

void RowMerge::LoadHeldWords(const SortedPiece& piece, size_t at, size_t count,
                             Item* to) const {
  if (_plan.StartsPacked()) {
    _plan.LoadPacked(to, count, [&](const RowWords::Source& source, auto use) {
      piece.WithWords(source, at, use);
    });
    return;
  }
  const uint64_t* const words = piece.words.Data() + at;
  for (size_t i = 0; i < count; ++i) {
    to[i].word = words[i];
  }
}

void RowMerge::LoadWords(Item* items, size_t count) const {
  constexpr size_t kAtOnce = 64;
  for (size_t begin = 0; begin < count; begin += kAtOnce) {
    const size_t size = std::min(count - begin, kAtOnce);
    _plan.PrefetchWords(items + begin, size, 0);
    _plan.SortKeys().Load(items + begin, size, 0);
  }
}

bool RowMerge::IsBefore(const Border& row, const Border& border) const {
  return ordering::BorderOrder(_plan.SortKeys().LessFrom(0))(row, border);
}

RowMerge::Slices RowMerge::AllRows() const {
  Slices slices;
  slices.reserve(_pieces.size() + _runs.size());
  for (const SortedPiece& piece : _pieces) {
    slices.push_back({slices.size(), 0, piece.size});
  }
  for (const SpilledRun& run : _runs) {
    slices.push_back({slices.size(), 0, run.size});
  }
  return slices;
}

size_t RowMerge::CountRows(const Slices& slices) {
  return absl::c_accumulate(slices, size_t{0},
                            [](size_t rows, const Slice& slice) {
                              return rows + slice.end - slice.begin;
                            });
}

bool RowMerge::HasPagesThatStartAlike() const {
  const auto keys = _plan.SortKeys();
  const auto is_less = keys.LessFrom(0);
  size_t read_at_once = 0;
  for (const SpilledRun& run : _runs) {
    size_t most = 0;
    size_t alike = 0;
    for (size_t page = 1; page < run.pages.size(); ++page) {
      const KeyBounds& bounds = run.pages[page].first_row;
      const bool starts_alike =
        !bounds.AreExact() &&
        !is_less(keys.ItemOf(run.pages[page - 1].first_row.Least()),
                 keys.ItemOf(bounds.Least()));
      alike = starts_alike ? alike + 1 : 0;
      most = std::max(most, alike);
    }
    read_at_once += most;
  }
  return read_at_once > _runs.size();
}

TrackedVector<RowMerge::Sample> RowMerge::SampleRows(const Slices& slices,
                                                     size_t step) const {
  TrackedVector<Sample> samples;
  for (const auto& [input, begin, end, reach] : slices) {
    if (input < _pieces.size()) {
      const SortedPiece& piece = _pieces[input];
      for (size_t row = begin + ordering::ScatteredRow(input, step); row < end;
           row += step) {
        const uint64_t at = piece.Row(row);
        __builtin_prefetch(RowAt(at));
        samples.push_back({{{0, at}, input, row}, step});
      }
      continue;
    }
    const SpilledRun& run = _runs[input - _pieces.size()];
    size_t counted = begin;
    for (size_t number = run.PageOf(begin) + 1;
         number < run.pages.size() && run.pages[number].first < end; ++number) {
      const SpilledPage& page = run.pages[number];
      const size_t middle = page.first + std::max(page.rows, step) / 2;
      if (middle >= counted + step) {
        const Item item{0, page.first_row.Least()};
        samples.push_back({page.first_row.AreExact()
                             ? Border{item, input, page.first}
                             : Border{item, _pieces.size() + _runs.size(), 0},
                           middle - counted});
        counted = middle;
      }
    }
  }
  LoadKeys(std::span{samples},
           [](Sample& sample) -> Item& { return sample.border.item; });
  return samples;
}

std::shared_ptr<const RowMerge::Edge> RowMerge::EdgeBefore(
  size_t part, const Edge* from) const {
  if (part == 0) {
    return _first;
  }
  if (part == _parts) {
    return _last;
  }
  SharedEdge& shared = _edges[part - 1];
  const absl::MutexLock lock{&shared.mutex};
  if (shared.edge) {
    return std::move(shared.edge);
  }
  HeldPages pages{_context, _allocator, _format};
  shared.edge = std::make_shared<const Edge>(from ? FindEdge(part, from, pages)
                                                  : FindEdge(part, pages));
  if (_exact_rows != 0) {
    shared.first_pages.reserve(_runs.size());
    for (size_t i = 0; i < _runs.size(); ++i) {
      const size_t first =
        FirstPage(_runs[i], _pieces.size() + i, *shared.edge, pages);
      shared.first_pages.push_back(pages.Take(_runs[i], first));
    }
  }
  return shared.edge;
}

TrackedVector<duckdb::AllocatedData> RowMerge::TakeFirstPages(
  size_t part) const {
  TrackedVector<duckdb::AllocatedData> pages;
  if (part != 0) {
    SharedEdge& shared = _edges[part - 1];
    const absl::MutexLock lock{&shared.mutex};
    pages = std::move(shared.first_pages);
  }
  pages.resize(_runs.size());
  return pages;
}

RowMerge::Edge RowMerge::FindEdge(size_t part, const Edge* from,
                                  HeldPages& pages) const {
  if (_exact_rows != 0) {
    return ExactEdge(_range.begin + part * _exact_rows, from, pages);
  }
  const Border& border = _borders[part - 1];
  return {border, RowsBefore(border, from), {}};
}

RowMerge::Edge RowMerge::FindEdge(size_t part, HeldPages& pages) const {
  if (!_finished) {
    return FindEdge(part, nullptr, pages);
  }
  Finished& finished = *_finished;
  std::shared_ptr<const Edge> from;
  size_t parts;
  {
    const absl::MutexLock lock{&finished.mutex};
    parts = finished.parts;
    from = parts == 0 ? _first : finished.edge;
    Searches& searches = finished.searches[parts];
    ++searches.count;
    searches.from = from;
  }
  const absl::Cleanup done = [&] {
    const absl::MutexLock lock{&finished.mutex};
    const auto searches = finished.searches.find(parts);
    if (--searches->second.count == 0) {
      finished.searches.erase(searches);
    }
  };
  return FindEdge(part, from.get(), pages);
}

RowMerge::Edge RowMerge::ExactEdge(size_t rank, const Edge* from,
                                   HeldPages& pages) const {
  constexpr size_t kFewRows = size_t{1} << 14;
  constexpr size_t kFirstSamples = size_t{1} << 11;
  Slices around = AllRows();
  size_t after = rank;
  if (from) {
    for (Slice& slice : around) {
      slice.begin = from->rows[slice.input];
      after -= slice.begin;
    }
  }
  if (from && !HasRuns()) {
    const double share =
      static_cast<double>(after) / static_cast<double>(CountRows(around));
    for (Slice& slice : around) {
      const auto rows = static_cast<double>(slice.end - slice.begin);
      slice.reach = 2 * static_cast<size_t>(share * rows) + 2;
    }
  }
  for (Slice& slice : around) {
    slice.end = std::min(slice.end, slice.begin + after + 1);
  }
  size_t left = CountRows(around);
  for (size_t samples = kFirstSamples; left > kFewRows; samples *= 2) {
    const bool has_read = NarrowTo(rank, samples, around, pages);
    const size_t before = std::exchange(left, CountRows(around));
    if (has_read && left > before / 2) {
      break;
    }
  }
  while (NarrowByPage(rank, around)) {
  }

  TrackedVector<Border> rows = RowsOf(around, pages);
  Edge edge;
  edge.rows.reserve(around.size());
  size_t nth = rank;
  for (const Slice& slice : around) {
    edge.rows.push_back(slice.begin);
    nth -= slice.begin;
  }
  ordering::Select(rows.data(), rows.size(), nth,
                   ordering::BorderOrder(_plan.SortKeys().LessFrom(0)));
  edge.border = rows[nth];
  for (const Border& row : std::span{rows}.first(nth)) {
    ++edge.rows[row.input];
  }
  if (edge.border.input >= _pieces.size()) {
    RowCopier copier{_format};
    edge.kept = copier.Block(
      _allocator, 1,
      _format.HeapBytes(1, [&](size_t) { return edge.border.item.row; }), false,
      [&](size_t, std::span<Item> row) { row[0] = edge.border.item; });
    edge.border.item.row = reinterpret_cast<uintptr_t>(edge.kept.get());
  }
  return edge;
}

bool RowMerge::NarrowTo(size_t rank, size_t wanted_samples, Slices& around,
                        HeldPages& pages) const {
  Slices read = around;
  for (Slice& slice : read) {
    if (slice.reach != 0) {
      slice.end = std::min(slice.end, slice.begin + slice.reach);
    }
  }
  const size_t step = std::max<size_t>(CountRows(read) / wanted_samples, 1);
  size_t rows_of_pages = 0;
  size_t fewest_of_page = 0;
  for (const Slice& slice : std::span{read}.subspan(_pieces.size())) {
    if (slice.begin != slice.end) {
      const SpilledRun& run = _runs[slice.input - _pieces.size()];
      const size_t rows = run.size / run.pages.size();
      fewest_of_page =
        rows_of_pages == 0 ? rows : std::min(fewest_of_page, rows);
      rows_of_pages += rows;
    }
  }
  const bool reads = rows_of_pages != 0 && step <= fewest_of_page;
  auto samples = SampleRows(read, step);
  if (samples.empty()) {
    return reads;
  }
  ordering::RankSamples(std::span{samples}, _plan.SortKeys().LessFrom(0));
  size_t near = rank;
  for (const Slice& slice : around) {
    near -= slice.begin;
  }
  const size_t error = RankError(read, step) + (reads ? 0 : rows_of_pages);
  const auto rows_near = [&](size_t rows) {
    const auto after = absl::c_upper_bound(
      samples, rows,
      [](size_t rows, const Sample& sample) { return rows < sample.before; });
    const Border& border = std::prev(after)->border;
    if (!reads) {
      return RowsNear(border, around);
    }
    auto exact = RowsBefore(border, around, pages);
    return RowCount{.least = exact, .most = std::move(exact)};
  };
  if (near > error) {
    const RowCount before = rows_near(near - error);
    if (absl::c_accumulate(before.most, size_t{0}) <= rank) {
      for (Slice& slice : around) {
        slice.begin = before.least[slice.input];
        slice.reach = 4 * error / around.size() + 1;
      }
    }
  }
  const RowCount behind = rows_near(near + error);
  const bool are_behind = absl::c_accumulate(behind.least, size_t{0}) > rank;
  for (Slice& slice : around) {
    slice.end = are_behind ? behind.most[slice.input] : slice.end;
    slice.reach = 0;
  }
  return reads;
}

bool RowMerge::NarrowByPage(size_t rank, Slices& around) const {
  size_t most_apart = 2;
  size_t input = 0;
  size_t middle = 0;
  for (const Slice& slice : std::span{around}.subspan(_pieces.size())) {
    if (slice.begin == slice.end) {
      continue;
    }
    const SpilledRun& run = _runs[slice.input - _pieces.size()];
    const size_t first = run.PageOf(slice.begin);
    const size_t last = run.PageOf(slice.end - 1);
    if (last - first > most_apart) {
      most_apart = last - first;
      input = slice.input;
      middle = std::midpoint(first, last);
    }
  }
  if (middle == 0) {
    return false;
  }
  const SpilledRun& run = _runs[input - _pieces.size()];
  HeldPages pages{_context, _allocator, _format};
  const Border border{_plan.SortKeys().ItemOf(pages.Rows(run, middle)), input,
                      run.pages[middle].first};
  const auto rows = RowsBefore(border, around, pages);
  const bool is_behind = absl::c_accumulate(rows, size_t{0}) > rank;
  for (Slice& slice : around) {
    (is_behind ? slice.end : slice.begin) = rows[slice.input];
  }
  return true;
}

size_t RowMerge::RankError(const Slices& slices, size_t step) const {
  double squares = 0;
  for (const auto& [input, begin, end, reach] : slices) {
    size_t distance = std::min(end - begin, step);
    if (input >= _pieces.size() && begin != end) {
      const SpilledRun& run = _runs[input - _pieces.size()];
      distance = std::max(distance, run.size / run.pages.size());
    }
    squares += static_cast<double>(distance) * static_cast<double>(distance);
  }
  return static_cast<size_t>(std::sqrt(squares)) + 1;
}

TrackedVector<RowMerge::Border> RowMerge::RowsOf(const Slices& slices,
                                                 HeldPages& pages) const {
  const size_t width = _format.Width();
  TrackedVector<Border> rows;
  for (const auto& [input, begin, end, reach] : slices) {
    if (input < _pieces.size()) {
      for (size_t row = begin; row < end; ++row) {
        const uint64_t at = _pieces[input].Row(row);
        __builtin_prefetch(RowAt(at));
        rows.push_back({{0, at}, input, row});
      }
      continue;
    }
    const SpilledRun& run = _runs[input - _pieces.size()];
    for (size_t row = begin; row < end;) {
      const size_t number = run.PageOf(row);
      const SpilledPage& page = run.pages[number];
      const uint64_t first = pages.Rows(run, number);
      for (; row < std::min(end, page.first + page.rows); ++row) {
        rows.push_back({{0, first + (row - page.first) * width}, input, row});
      }
    }
  }
  LoadKeys(std::span{rows}, [](Border& row) -> Item& { return row.item; });
  return rows;
}

TrackedVector<size_t> RowMerge::RowsBefore(const Border& border,
                                           const Edge* from) const {
  Slices pieces = AllRows();
  pieces.resize(_pieces.size());
  if (from) {
    for (Slice& slice : pieces) {
      slice.begin = from->rows[slice.input];
      slice.reach = 2 * (Rows() / (_parts * pieces.size()) + 1);
    }
  }
  TrackedVector<size_t> rows(pieces.size());
  SearchPieces(border, pieces, rows);
  return rows;
}

TrackedVector<size_t> RowMerge::RowsBefore(const Border& border,
                                           const Slices& around,
                                           HeldPages& pages) const {
  TrackedVector<size_t> rows(around.size());
  SearchPieces(border, std::span{around}.first(_pieces.size()), rows);
  for (const Slice& slice : std::span{around}.subspan(_pieces.size())) {
    rows[slice.input] = RowsBefore(slice, border, pages);
  }
  return rows;
}

size_t RowMerge::RowsBefore(const Slice& slice, const Border& border,
                            HeldPages& pages) const {
  const SpilledRun& run = _runs[slice.input - _pieces.size()];
  const PageRange within = run.PagesOf(slice.begin, slice.end);
  const size_t before = PagesBefore(run, slice.input, border, within, pages);
  if (before == within.begin) {
    return slice.begin;
  }
  const SpilledPage& page = run.pages[before - 1];
  return std::clamp(
    page.first +
      RowsBefore(slice.input, pages.Rows(run, before - 1), page, border),
    slice.begin, slice.end);
}

RowMerge::RowCount RowMerge::RowsNear(const Border& border,
                                      const Slices& around) const {
  RowCount rows;
  rows.least.resize(around.size());
  SearchPieces(border, std::span{around}.first(_pieces.size()), rows.least);
  rows.most = rows.least;
  for (size_t i = 0; i < _runs.size(); ++i) {
    const SpilledRun& run = _runs[i];
    const Slice& slice = around[_pieces.size() + i];
    const PageCount pages = PagesNear(run, slice.input, border);
    const size_t least =
      pages.least == 0 ? 0 : run.pages[pages.least - 1].first;
    const size_t most =
      pages.most == run.pages.size() ? run.size : run.pages[pages.most].first;
    rows.least[slice.input] = std::clamp(least, slice.begin, slice.end);
    rows.most[slice.input] = std::clamp(most, slice.begin, slice.end);
  }
  return rows;
}

void RowMerge::SearchPieces(const Border& border, std::span<const Slice> pieces,
                            TrackedVector<size_t>& rows) const {
  const auto next_row = [](const Slice& slice) {
    const size_t size = slice.end - slice.begin;
    const bool gallops = slice.reach != 0 && slice.reach < size;
    return slice.begin + (gallops ? slice.reach : size / 2);
  };
  Slices searches{pieces.begin(), pieces.end()};
  absl::c_partition(searches, [&](const Slice& search) {
    return HoldsWords(_pieces[search.input]);
  });
  ScratchVector<Item> items(pieces.size());
  while (true) {
    size_t left = 0;
    for (const Slice& search : searches) {
      if (search.begin == search.end) {
        rows[search.input] = search.begin;
      } else {
        _pieces[search.input].Prefetch(next_row(search));
        searches[left++] = search;
      }
    }
    if (left == 0) {
      return;
    }
    searches.resize(left);
    size_t held = 0;
    for (size_t i = 0; i < left; ++i) {
      const SortedPiece& piece = _pieces[searches[i].input];
      const size_t row = next_row(searches[i]);
      items[i].row = piece.Row(row);
      if (HoldsWords(piece)) {
        LoadHeldWords(piece, row, 1, &items[i]);
        ++held;
      }
    }
    if (held != left) {
      _plan.SortKeys().Load(items.data() + held, left - held, 0);
    }
    for (size_t i = 0; i < left; ++i) {
      Slice& search = searches[i];
      const size_t row = next_row(search);
      if (IsBefore({items[i], search.input, row}, border)) {
        search.begin = row + 1;
        search.reach *= 2;
      } else {
        search.end = row;
        search.reach = 0;
      }
    }
  }
}

size_t RowMerge::RowsBefore(size_t input, uint64_t rows,
                            const SpilledPage& page,
                            const Border& border) const {
  return PartitionIndex(0, page.rows, [&](size_t row) {
    return IsBefore({_plan.SortKeys().ItemOf(rows + row * _format.Width()),
                     input, page.first + row},
                    border);
  });
}

RowMerge::PageCount RowMerge::PagesNear(const SpilledRun& run, size_t input,
                                        const Border& border) const {
  const size_t pages = run.pages.size();
  const auto is_before = [&](size_t page, uint64_t first_row) {
    return IsBefore(
      {_plan.SortKeys().ItemOf(first_row), input, run.pages[page].first},
      border);
  };
  const size_t least = PartitionIndex(0, pages, [&](size_t page) {
    return is_before(page, run.pages[page].first_row.Most());
  });
  const size_t most = GallopIndex(least, pages, [&](size_t page) {
    return is_before(page, run.pages[page].first_row.Least());
  });
  return {least, most};
}

size_t RowMerge::PagesBefore(const SpilledRun& run, size_t input,
                             const Border& border, PageRange within,
                             HeldPages& pages) const {
  const PageCount near = PagesNear(run, input, border);
  return PartitionIndex(
    std::clamp(near.least, within.begin, within.end),
    std::clamp(near.most, within.begin, within.end), [&](size_t page) {
      return IsBefore({_plan.SortKeys().ItemOf(pages.Rows(run, page)), input,
                       run.pages[page].first},
                      border);
    });
}

size_t RowMerge::FirstPage(const SpilledRun& run, size_t input,
                           const Edge& from, HeldPages& pages) const {
  if (input < from.rows.size()) {
    return run.PagesEndedBy(from.rows[input]);
  }
  const size_t before =
    PagesBefore(run, input, from.border, {0, run.pages.size()}, pages);
  return before == 0 ? 0 : before - 1;
}

size_t RowMerge::EndPage(const SpilledRun& run, size_t input, const Edge& until,
                         HeldPages& pages) const {
  if (input < until.rows.size()) {
    const size_t before = until.rows[input];
    return before == 0 ? 0 : run.PageOf(before - 1) + 1;
  }
  return PagesBefore(run, input, until.border, {0, run.pages.size()}, pages);
}

size_t RowMerge::PassedPages(const SpilledRun& run, size_t input,
                             const Edge& edge) const {
  if (input < edge.rows.size()) {
    return run.PagesEndedBy(edge.rows[input]);
  }
  const size_t before = PagesNear(run, input, edge.border).least;
  return before == 0 ? 0 : before - 1;
}

void RowMerge::FinishPart(size_t part, std::shared_ptr<const Edge> until) {
  if (!_finished) {
    return;
  }
  constexpr size_t kTimesFreed = 64;
  Unneeded unneeded;
  {
    Finished& finished = *_finished;
    const absl::MutexLock lock{&finished.mutex};
    auto& later = finished.later;
    later.emplace(part, std::move(until));
    for (auto next = later.begin();
         next != later.end() && next->first == finished.parts;
         next = later.erase(next)) {
      finished.edge = std::move(next->second);
      ++finished.parts;
    }
    const auto oldest = finished.searches.begin();
    const bool are_searched = oldest != finished.searches.end();
    const size_t passed = are_searched ? oldest->first : finished.parts;
    if (passed == _parts ||
        passed > finished.freed_parts + _parts / kTimesFreed) {
      finished.freed_parts = passed;
      unneeded = TakeUnneeded(finished, are_searched ? oldest->second.from.get()
                                                     : finished.edge.get());
    }
  }
  for (auto& block : unneeded.blocks) {
    const size_t bytes = block.GetSize();
    block.Reset();
    _freed_bytes.fetch_add(bytes, std::memory_order_relaxed);
  }
}

RowMerge::Unneeded RowMerge::TakeUnneeded(Finished& finished,
                                          const Edge* edge) {
  const bool are_all = finished.freed_parts == _parts;
  Unneeded unneeded;
  for (size_t i = 0; i < _pieces.size() && !are_all; ++i) {
    for (auto& block : _pieces[i].BlocksBefore(edge->rows[i])) {
      if (block.IsSet()) {
        unneeded.blocks.push_back(std::exchange(block, {}));
      }
    }
  }
  finished.passed_pages.resize(_runs.size());
  for (size_t i = 0; i < _runs.size(); ++i) {
    auto& pages = _runs[i].pages;
    const size_t end =
      are_all ? pages.size() : PassedPages(_runs[i], _pieces.size() + i, *edge);
    for (size_t& page = finished.passed_pages[i]; page < end; ++page) {
      auto file = std::move(pages[page].file);
      if (unneeded.files.empty() || unneeded.files.back() != file) {
        unneeded.files.push_back(std::move(file));
      }
    }
  }
  return unneeded;
}

RowMerge::PartSource::PartSource(RowMerge& merge, size_t part)
  : _merge{merge},
    _part{part},
    _from{merge.EdgeBefore(part, nullptr)},
    _until{merge.EdgeBefore(part + 1, _from.get())} {
  SDB_ASSERT(part < merge.Parts());
  const size_t pieces = merge._pieces.size();
  _inputs.reserve(pieces + merge._runs.size());
  for (size_t i = 0; i < pieces; ++i) {
    const SortedPiece& piece = merge._pieces[i];
    const bool holds_words = merge.HoldsWords(piece);
    const size_t end = _until ? _until->rows[i] : piece.size;
    for (size_t begin = _from ? _from->rows[i] : 0; begin < end;) {
      const size_t block_end = std::min(end, piece.BlockEnd(begin));
      _inputs.push_back({
        .first_row = piece.Row(begin),
        .addresses = piece.addresses ? piece.addresses.Data() + begin : nullptr,
        .words = holds_words ? piece.words.Data() + begin : nullptr,
        .size = block_end - begin,
        .piece = &piece,
        .number = i,
        .begin = begin,
      });
      begin = block_end;
    }
  }
  auto first_pages = merge.TakeFirstPages(part);
  HeldPages pages{merge._context, merge._allocator, merge._format};
  for (size_t i = 0; i < merge._runs.size(); ++i) {
    const SpilledRun& run = merge._runs[i];
    const size_t input = pieces + i;
    const size_t first = _from ? merge.FirstPage(run, input, *_from, pages) : 0;
    const size_t end =
      _until ? merge.EndPage(run, input, *_until, pages) : run.pages.size();
    if (first < end) {
      const SpilledPage& last = run.pages[end - 1];
      const size_t begin = run.pages[first].first;
      auto& first_page = first_pages[i];
      if (!first_page.IsSet()) {
        first_page = pages.Take(run, first);
      }
      _inputs.push_back({
        .size = last.first + last.rows - begin,
        .run = std::make_unique<RunPages>(merge, run, first, end,
                                          std::move(first_page)),
        .number = input,
        .begin = begin,
      });
    }
  }
}

size_t RowMerge::PartSource::First() const {
  if (!_from) {
    return 0;
  }
  SDB_ASSERT(_merge._exact_rows != 0 || _merge._runs.empty());
  return absl::c_accumulate(_from->rows, size_t{0});
}

size_t RowMerge::PartSource::RoundRows() const {
  return RoundRowsOf(_merge._row_bytes, _inputs.size(), _merge._threads);
}

bool RowMerge::PartSource::Borders(std::vector<Border>& borders) const {
  constexpr size_t kSamplesPerRound = 4;
  if (_merge._pages_start_alike) {
    return false;
  }
  Slices slices;
  slices.reserve(_inputs.size());
  size_t rows = 0;
  for (const Input& input : _inputs) {
    slices.push_back({input.number, input.begin, input.begin + input.size});
    rows += input.size;
  }
  const size_t round = RoundRows();
  if (rows > round) {
    auto samples = _merge.SampleRows(slices, round / kSamplesPerRound);
    borders = ordering::ChooseBorders(std::span{samples}, rows / round + 1,
                                      SortKeys().LessFrom(0));
  }
  return true;
}

void RowMerge::PartSource::Prefetch(const Item* items, size_t count) const {
  if (_merge._plan.StartsPacked()) {
    return;
  }
  for (size_t i = 0; i < count; ++i) {
    __builtin_prefetch(RowAt(items[i].row));
  }
  _merge._plan.PrefetchWords(items, count, 0);
}

void RowMerge::PartSource::Forget() {
  for (Input& input : _inputs) {
    if (input.run) {
      input.run->reader.Forget();
    }
  }
}

size_t RowMerge::PartSource::RowsFrom(size_t input, size_t begin, size_t count,
                                      Item* to) const {
  const Input& from = _inputs[input];
  const size_t width = _merge._format.Width();
  if (from.run) {
    const auto rows = from.run->reader.RowsFrom(begin);
    const size_t size = std::min(count, rows.size);
    for (size_t i = 0; i < size; ++i) {
      to[i].row = rows.first + i * width;
    }
    return size;
  }
  const size_t size = std::min(count, from.size - begin);
  if (from.addresses) {
    for (size_t i = 0; i < size; ++i) {
      to[i].row = from.addresses[begin + i];
    }
    return size;
  }
  const uint64_t rows = from.first_row + begin * width;
  for (size_t i = 0; i < size; ++i) {
    to[i].row = rows + i * width;
  }
  return size;
}

ordering::WordRow RowMerge::PartSource::Least(size_t input) const {
  const Input& from = _inputs[input];
  SDB_ASSERT(from.run);
  return SortKeys().ItemOf(
    from.run->run.pages[from.run->first].first_row.Least());
}

ordering::WordRow RowMerge::PartSource::At(size_t input, size_t row) const {
  const Input& from = _inputs[input];
  return SortKeys().ItemOf(from.run ? from.run->reader.RowsFrom(row).first
                                    : from.piece->Row(from.begin + row));
}

RunReader::Cut RowMerge::PartSource::CutPage(const Input& from, size_t page,
                                             uint64_t rows) const {
  const SpilledPage& read = from.run->run.pages[page];
  const size_t begin =
    _from && page == from.run->first
      ? _merge.RowsBefore(from.number, rows, read, _from->border)
      : 0;
  const size_t end =
    _until && page + 1 == from.run->end
      ? _merge.RowsBefore(from.number, rows, read, _until->border)
      : read.rows;
  return {begin, std::max(begin, end)};
}

void RowMerge::PartSource::ReadPages(Input& from, size_t kept, size_t begin) {
  RunReader& reader = from.run->reader;
  while (begin == reader.Known() && !reader.Ended()) {
    reader.ReadNext(kept, [&](size_t page, uint64_t rows) {
      const auto cut = CutPage(from, page, rows);
      from.begin += cut.begin;
      return cut;
    });
  }
}

void RowMerge::PartSource::Locate(std::span<ordering::InputRows> rows,
                                  Item* to) {
  const size_t width = _merge._format.Width();
  for (auto& [input, kept, begin, count] : rows) {
    Input& from = _inputs[input];
    if (from.run) {
      ReadPages(from, kept, begin);
    }
    count = begin == Known(input) ? 0 : RowsFrom(input, begin, count, to);
    if (count == 0) {
      continue;
    }
    if (from.words) {
      PrefetchBlock(from.words + begin, count * sizeof(uint64_t),
                    ABSL_CACHELINE_SIZE);
    } else if (from.addresses) {
      for (size_t i = 0; i < count; ++i) {
        __builtin_prefetch(RowAt(to[i].row));
      }
    } else {
      PrefetchBlock(RowAt(to->row), count * width,
                    std::max<size_t>(width, ABSL_CACHELINE_SIZE));
    }
    to += count;
  }
}

void RowMerge::PartSource::LoadLocated(
  std::span<const ordering::InputRows> rows, Item* items) const {
  if (!_merge._holds_words) {
    size_t count = 0;
    for (const auto& each : rows) {
      count += each.count;
    }
    _merge.LoadWords(items, count);
    return;
  }
  for (const auto& [input, kept, begin, count] : rows) {
    if (const Input& from = _inputs[input]; from.words) {
      _merge.LoadHeldWords(*from.piece, from.begin + begin, count, items);
    } else {
      _merge.LoadWords(items, count);
    }
    items += count;
  }
}

RowMerge::Scan::Scan(RowMerge& merge, size_t part, Buffers& buffers)
  : _source{merge, part},
    _merge{std::in_place, _source, buffers},
    _left_in_batch{merge._batch_rows} {}

size_t RowMerge::Scan::Next(std::span<ordering::WordRow> rows) {
  return Take(rows.size(),
              [&](size_t at, std::span<const ordering::WordRow> taken) {
                std::copy_n(taken.data(), taken.size(), rows.data() + at);
              });
}

size_t RowMerge::Scan::NextWords(std::span<ordering::WordRow> rows) {
  return Take(rows.size(),
              [&](size_t at, std::span<const ordering::WordRow> taken) {
                auto* const to = rows.data() + at;
                std::copy_n(taken.data(), taken.size(), to);
                if (_given.count != 0) {
                  const ordering::InputRows run{_given.input, 0, _given.begin,
                                                taken.size()};
                  _source.LoadLocated({&run, 1}, to);
                }
              });
}

template<typename Use>
size_t RowMerge::Scan::Take(size_t count, Use use) {
  std::array<ordering::WordRow, 256> located;
  size_t taken = 0;
  while (taken != count && (!_given.Empty() || Fetch())) {
    if (_given.count != 0) {
      const size_t size = _source.RowsFrom(
        _given.input, _given.begin,
        std::min({count - taken, _given.count, located.size()}),
        located.data());
      use(taken, std::span{located}.first(size));
      _given.begin += size;
      _given.count -= size;
      taken += size;
      continue;
    }
    const auto rows =
      _given.items.first(std::min(count - taken, _given.items.size()));
    use(taken, rows);
    _given.items = _given.items.subspan(rows.size());
    taken += rows.size();
  }
  return taken;
}

size_t RowMerge::Scan::Peek(std::span<duckdb::data_ptr_t> to) const {
  std::array<ordering::WordRow, 256> located;
  auto rows = _given.items;
  if (_given.count != 0) {
    rows = std::span{located}.first(_source.RowsFrom(
      _given.input, _given.begin,
      std::min({_given.count, located.size(), to.size()}), located.data()));
  }
  const size_t count = std::min(rows.size(), to.size());
  for (size_t i = 0; i < count; ++i) {
    to[i] = RowAt(rows[i].row);
  }
  return count;
}

size_t RowMerge::Scan::Next(RowGatherer& gatherer, duckdb::DataChunk& to,
                            size_t most) {
  duckdb::data_ptr_t* const locations = gatherer.Rows();
  const size_t count =
    Take(std::min(most, _left_in_batch),
         [&](size_t at, std::span<const ordering::WordRow> rows) {
           for (size_t i = 0; i < rows.size(); ++i) {
             locations[at + i] = RowAt(rows[i].row);
           }
         });
  _left_in_batch -= count;
  if (_left_in_batch == 0) {
    _left_in_batch = _source.Merge()._batch_rows;
  }
  if (count != 0) {
    std::array<duckdb::data_ptr_t, STANDARD_VECTOR_SIZE> next;
    const auto ahead = std::span{next}.first(gatherer.RowsAhead());
    gatherer.Gather(count, to, ahead.first(Peek(ahead)));
  }
  return count;
}

void RowMerge::Scan::WritePages(PageWriter& writer) {
  auto& context = _source.Merge()._context;
  std::array<ordering::WordRow, STANDARD_VECTOR_SIZE> rows;
  while (const size_t count = Next(rows)) {
    context.InterruptCheck();
    writer.Add(std::span{rows}.first(count));
    Forget();
  }
  writer.Finish();
}

SortedPiece RowMerge::Scan::WritePiece() {
  const RowMerge& merge = _source.Merge();
  const RowFormat& format = merge._format;
  const size_t count = merge.Rows();
  SortedPiece piece;
  piece.size = count;
  piece.width = format.Width();
  piece.ranges = merge._ranges;
  if (format.KeysInRows()) {
    RowCopier copier{format};
    piece.rows.push_back(
      copier.Block(merge._allocator, count, 0, true,
                   [&](size_t, std::span<ordering::WordRow> rows) {
                     merge._context.InterruptCheck();
                     const size_t given = Next(rows);
                     SDB_ASSERT(given == rows.size());
                   }));
    return piece;
  }
  piece.addresses = {merge._allocator, count};
  if (merge._holds_words) {
    piece.words = {merge._allocator, count};
    piece.fields = format.StartFields(piece.ranges);
  }
  uint64_t* const addresses = piece.addresses.Data();
  uint64_t* const words = piece.words.Data();
  std::array<ordering::WordRow, STANDARD_VECTOR_SIZE> rows;
  for (size_t begin = 0; begin != count;) {
    merge._context.InterruptCheck();
    const size_t given = words ? NextWords(rows) : Next(rows);
    for (size_t i = 0; i < given; ++i) {
      addresses[begin + i] = rows[i].row;
    }
    for (size_t i = 0; words && i < given; ++i) {
      words[begin + i] = rows[i].word;
    }
    begin += given;
  }
  return piece;
}

bool RowMerge::Scan::Fetch() {
  if (!_merge) {
    return false;
  }
  _given = _merge->Next();
  if (_given.Empty()) {
    _merge.reset();
    return false;
  }
  return true;
}

}  // namespace irs
