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

#include "iresearch/common/sorting/row_merge.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/optimization.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <iterator>
#include <span>
#include <utility>

#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/default_init_allocator.hpp"
#include "iresearch/utils/lower_bound.hpp"
#include "iresearch/utils/math_utils.hpp"
#include "iresearch/utils/ordering/select.hpp"

namespace irs {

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

bool ReadsInPlace(const SortedPieces& pieces) {
  return absl::c_any_of(
    pieces, [](const SortedPiece& piece) { return piece.IsKept(); });
}

size_t RoundRowsOf(const RowFormat& format, const SortedPieces& pieces,
                   size_t inputs) {
  const size_t row_bytes = ReadsInPlace(pieces) ? 0 : format.Width();
  return ordering::RoundRows(inputs,
                             row_bytes + 2 * sizeof(ordering::WordRow));
}

RowMerge::RowMerge(duckdb::ClientContext& context, const RowFormat& format,
                   SortedPieces pieces, SpilledRuns runs, MergeParts parts)
  : _context{context},
    _allocator{duckdb::BufferAllocator::Get(context)},
    _format{format},
    _pieces{std::move(pieces)},
    _runs{std::move(runs)},
    _ranges{RangesOf(format.Columns().Keys().size(), _pieces, _runs)},
    _plan{format.PlanFor(_ranges)},
    _exact_rows{parts.exact_rows},
    _range{parts.range} {
  for (const SortedPiece& piece : _pieces) {
    _rows += piece.size;
  }
  for (const SpilledRun& run : _runs) {
    _rows += run.size;
  }
  _range.end = std::min(_range.end, _rows);
  SDB_ASSERT(_range.begin < _range.end);
  Slices read = AllRows();
  if (_range.begin != 0) {
    _first = ExactEdge(_range.begin);
    for (Slice& slice : read) {
      slice.begin = _first->rows[slice.input];
    }
  }
  if (_range.end != _rows) {
    _last = ExactEdge(_range.end);
    for (Slice& slice : read) {
      slice.end = _last->rows[slice.input];
    }
  }
  if (_exact_rows != 0) {
    _parts = math::DivCeil64(Rows(), _exact_rows);
  } else if (parts.count > 1) {
    constexpr size_t kSamplesPerPart = 16;
    const size_t step = Rows() / (parts.count * kSamplesPerPart);
    auto samples = SampleRows(read, std::max<size_t>(step, 1));
    _borders = ordering::ChooseBorders(std::span{samples}, parts.count,
                                       _plan.SortKeys().LessFrom(0));
    _parts = _borders.size() + 1;
  }
  _edges = std::make_unique<SharedEdge[]>(_parts - 1);
}

ordering::WordRow RowMerge::ItemOf(uint64_t row) const {
  Item item{0, row};
  _plan.SortKeys().Load(&item, 1, 0);
  return item;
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

bool RowMerge::HoldsStartTexts(const SortedPiece& piece) const {
  return piece.IsKept() && !_plan.StartsPacked() &&
         piece.ranges[_plan.StartText().key].shared.bytes.size() ==
           _plan.SharedStart();
}

void RowMerge::LoadWords(const SortedPiece* piece, size_t at, size_t count,
                         Item* to) const {
  if (piece && piece->IsKept() && _plan.StartsPacked()) {
    _plan.LoadPacked(to, count, [&](const RowValues::Source& source, auto use) {
      piece->WithWords(source, at, use);
    });
  } else if (piece && HoldsStartTexts(*piece)) {
    const uint64_t* const words = piece->words.get() + at;
    for (size_t i = 0; i < count; ++i) {
      to[i].word = words[i];
    }
  } else {
    _plan.LoadFromMemory(to, count);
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
  return absl::c_accumulate(
    slices, size_t{0}, [](size_t rows, const Slice& slice) {
      return rows + slice.end - slice.begin;
    });
}

std::vector<RowMerge::Sample> RowMerge::SampleRows(const Slices& slices,
                                                   size_t step) const {
  std::vector<Sample> samples;
  for (const auto& [input, begin, end] : slices) {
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
        const auto at = reinterpret_cast<uintptr_t>(page.first_row.get());
        samples.push_back({{{0, at}, input, page.first}, middle - counted});
        counted = middle;
      }
    }
  }
  LoadKeys(std::span{samples},
           [](Sample& sample) -> Item& { return sample.border.item; });
  return samples;
}

const RowMerge::Edge* RowMerge::EdgeBefore(size_t part) const {
  if (part == 0) {
    return _first ? &*_first : nullptr;
  }
  if (part == _parts) {
    return _last ? &*_last : nullptr;
  }
  SharedEdge& shared = _edges[part - 1];
  const absl::MutexLock lock{&shared.mutex};
  if (!shared.edge) {
    if (_exact_rows != 0) {
      shared.edge = ExactEdge(_range.begin + part * _exact_rows);
    } else {
      const Border& border = _borders[part - 1];
      shared.edge = Edge{border, RowsBefore(border), {}};
    }
  }
  return &*shared.edge;
}

RowMerge::Edge RowMerge::ExactEdge(size_t rank) const {
  constexpr size_t kFewRows = size_t{1} << 14;
  constexpr size_t kFirstSamples = size_t{1} << 11;
  HeldPages pages{_context, _allocator, _format};
  Slices around = AllRows();
  size_t left = _rows;
  for (size_t samples = kFirstSamples; left > kFewRows; samples *= 2) {
    NarrowTo(rank, samples, around, pages);
    const size_t before = std::exchange(left, CountRows(around));
    if (HasRuns() && left > before / 2) {
      break;
    }
  }

  std::vector<Border> rows = RowsOf(around, pages);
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
    edge.kept = RowCopier{_format}.Page(
      _allocator, 1,
      [&](size_t, std::span<Item> row) { row[0] = edge.border.item; });
    edge.border.item.row = reinterpret_cast<uintptr_t>(edge.kept.get());
  }
  return edge;
}

void RowMerge::NarrowTo(size_t rank, size_t wanted_samples, Slices& around,
                        HeldPages& pages) const {
  const size_t step = std::max<size_t>(CountRows(around) / wanted_samples, 1);
  auto samples = SampleRows(around, step);
  if (samples.empty()) {
    return;
  }
  ordering::RankSamples(std::span{samples}, _plan.SortKeys().LessFrom(0));
  size_t near = rank;
  for (const Slice& slice : around) {
    near -= slice.begin;
  }
  const size_t error = RankError(around, step);
  const auto rows_near = [&](size_t rows) {
    const auto after = absl::c_upper_bound(
      samples, rows,
      [](size_t rows, const Sample& sample) { return rows < sample.before; });
    return RowsBefore(std::prev(after)->border, around, pages);
  };
  if (near > error) {
    const auto begins = rows_near(near - error);
    if (absl::c_accumulate(begins, size_t{0}) <= rank) {
      for (Slice& slice : around) {
        slice.begin = begins[slice.input];
      }
    }
  }
  const auto ends = rows_near(near + error);
  if (absl::c_accumulate(ends, size_t{0}) > rank) {
    for (Slice& slice : around) {
      slice.end = ends[slice.input];
    }
  }
}

size_t RowMerge::RankError(const Slices& slices, size_t step) const {
  double squares = 0;
  for (const auto& [input, begin, end] : slices) {
    size_t distance = std::min(end - begin, step);
    if (input >= _pieces.size() && begin != end) {
      const SpilledRun& run = _runs[input - _pieces.size()];
      distance = std::max(distance, run.size / run.pages.size());
    }
    squares += static_cast<double>(distance) * static_cast<double>(distance);
  }
  return static_cast<size_t>(std::sqrt(squares)) + 1;
}

std::vector<RowMerge::Border> RowMerge::RowsOf(const Slices& slices,
                                               HeldPages& pages) const {
  const size_t width = _format.Width();
  std::vector<Border> rows;
  for (const auto& [input, begin, end] : slices) {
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

std::vector<size_t> RowMerge::RowsBefore(const Border& border) const {
  Slices pieces = AllRows();
  pieces.resize(_pieces.size());
  std::vector<size_t> rows(_pieces.size());
  SearchPieces(border, std::move(pieces), rows);
  return rows;
}

std::vector<size_t> RowMerge::RowsBefore(const Border& border,
                                         const Slices& around,
                                         HeldPages& pages) const {
  std::vector<size_t> rows(around.size());
  SearchPieces(border, {around.begin(), around.begin() + _pieces.size()}, rows);
  for (size_t i = 0; i < _runs.size(); ++i) {
    const SpilledRun& run = _runs[i];
    const size_t input = _pieces.size() + i;
    size_t before = 0;
    if (const size_t number = PagesBefore(run, input, border); number != 0) {
      const SpilledPage& page = run.pages[number - 1];
      before = page.first + RowsBefore(input, pages.Rows(run, number - 1),
                                       page, border);
    }
    rows[input] = std::clamp(before, around[input].begin, around[input].end);
  }
  return rows;
}

void RowMerge::SearchPieces(const Border& border, Slices open,
                            std::vector<size_t>& rows) const {
  const auto middle = [](const Slice& slice) {
    return slice.begin + (slice.end - slice.begin) / 2;
  };
  while (!open.empty()) {
    size_t left = 0;
    for (const Slice& slice : open) {
      if (slice.begin == slice.end) {
        rows[slice.input] = slice.begin;
      } else {
        _pieces[slice.input].Prefetch(middle(slice));
        open[left++] = slice;
      }
    }
    open.resize(left);
    for (Slice& slice : open) {
      const SortedPiece& piece = _pieces[slice.input];
      const size_t row = middle(slice);
      Item item{0, piece.Row(row)};
      LoadWords(&piece, row, 1, &item);
      if (IsBefore({item, slice.input, row}, border)) {
        slice.begin = row + 1;
      } else {
        slice.end = row;
      }
    }
  }
}

size_t RowMerge::RowsBefore(size_t input, uint64_t rows,
                            const SpilledPage& page,
                            const Border& border) const {
  return PartitionIndex(0, page.rows, [&](size_t row) {
    return IsBefore(
      {ItemOf(rows + row * _format.Width()), input, page.first + row}, border);
  });
}

size_t RowMerge::PagesBefore(const SpilledRun& run, size_t input,
                             const Border& border) const {
  return PartitionIndex(0, run.pages.size(), [&](size_t i) {
    const SpilledPage& page = run.pages[i];
    return IsBefore({ItemOf(page), input, page.first}, border);
  });
}

RowMerge::PartSource::PartSource(const RowMerge& merge, size_t part)
  : _merge{merge},
    _from{merge.EdgeBefore(part)},
    _until{merge.EdgeBefore(part + 1)} {
  SDB_ASSERT(part < merge.Parts());
  const size_t pieces = merge._pieces.size();
  for (size_t i = 0; i < pieces; ++i) {
    const SortedPiece& piece = merge._pieces[i];
    const size_t begin = _from ? _from->rows[i] : 0;
    const size_t end = _until ? _until->rows[i] : piece.size;
    if (begin < end) {
      _inputs.push_back(
        {.number = i, .size = end - begin, .piece = &piece, .begin = begin});
    }
  }
  for (size_t i = 0; i < merge._runs.size(); ++i) {
    const SpilledRun& run = merge._runs[i];
    const size_t input = pieces + i;
    const size_t before =
      _from ? merge.PagesBefore(run, input, _from->border) : 0;
    const size_t first = before == 0 ? 0 : before - 1;
    const size_t end =
      _until ? merge.PagesBefore(run, input, _until->border) : run.pages.size();
    if (first < end) {
      const SpilledPage& last = run.pages[end - 1];
      _inputs.push_back({
        .number = input,
        .size = last.first + last.rows - run.pages[first].first,
        .begin = run.pages[first].first,
        .run = &run,
        .first_page = first,
        .end_page = end,
        .reader = std::make_unique<RunReader>(merge._context, merge._allocator,
                                              merge._format, run, first, end),
      });
    }
  }
}

size_t RowMerge::PartSource::First() const {
  SDB_ASSERT(_merge._exact_rows != 0 || _merge._runs.empty());
  return _from ? absl::c_accumulate(_from->rows, size_t{0}) : 0;
}

size_t RowMerge::PartSource::RoundRows() const {
  return RoundRowsOf(_merge._format, _merge._pieces, _inputs.size());
}

std::vector<RowMerge::Border> RowMerge::PartSource::Borders() const {
  constexpr size_t kSamplesPerRound = 4;
  Slices slices;
  slices.reserve(_inputs.size());
  size_t rows = 0;
  for (const Input& input : _inputs) {
    slices.push_back({input.number, input.begin, input.begin + input.size});
    rows += input.size;
  }
  const size_t round = RoundRows();
  if (rows <= round) {
    return {};
  }
  auto samples = _merge.SampleRows(slices, round / kSamplesPerRound);
  return ordering::ChooseBorders(std::span{samples}, rows / round + 1,
                                 SortKeys().LessFrom(0));
}

void RowMerge::PartSource::Expect(size_t input, size_t begin,
                                  size_t count) const {
  const Input& from = _inputs[input];
  if (from.reader) {
    return;
  }
  const SortedPiece& piece = *from.piece;
  const size_t row = from.begin + begin;
  const size_t rows = std::min(from.size - begin, count);
  const auto expect = [](const auto* first, size_t bytes) {
    constexpr size_t kMost = 16 * ABSL_CACHELINE_SIZE;
    for (size_t at = 0; at < std::min(bytes, kMost);
         at += ABSL_CACHELINE_SIZE) {
      __builtin_prefetch(reinterpret_cast<const char*>(first) + at);
    }
  };
  if (piece.IsKept()) {
    expect(piece.order.get() + row, rows * sizeof(uint64_t));
    expect(piece.words.get() + row, rows * sizeof(uint64_t));
  } else {
    expect(RowAt(piece.Row(row)), rows * piece.width);
  }
}

void RowMerge::PartSource::Prefetch(size_t input, const Item* items,
                                    size_t count) const {
  const Input& from = _inputs[input];
  if (from.reader || !_merge.HoldsStartTexts(*from.piece)) {
    return;
  }
  for (size_t i = 0; i < count; ++i) {
    __builtin_prefetch(RowAt(items[i].row));
  }
  _merge._plan.PrefetchWords(items, count, 0);
}

void RowMerge::PartSource::Forget() {
  for (Input& input : _inputs) {
    if (input.reader) {
      input.reader->Forget();
    }
  }
}

size_t RowMerge::PartSource::RowsFrom(size_t input, size_t begin, size_t count,
                                      Item* to) const {
  const Input& from = _inputs[input];
  const size_t width = _merge._format.Width();
  if (from.reader) {
    const auto rows = from.reader->RowsFrom(begin);
    const size_t size = std::min(count, rows.size);
    for (size_t i = 0; i < size; ++i) {
      to[i].row = rows.first + i * width;
    }
    return size;
  }
  const SortedPiece& piece = *from.piece;
  const size_t first = from.begin + begin;
  if (piece.IsKept()) {
    const size_t size = std::min(count, from.size - begin);
    const uint64_t* const order = piece.order.get() + first;
    for (size_t i = 0; i < size; ++i) {
      to[i].row = order[i];
    }
    return size;
  }
  const size_t size =
    std::min({count, from.size - begin, piece.PageEnd(first) - first});
  const uint64_t rows = piece.Row(first);
  for (size_t i = 0; i < size; ++i) {
    to[i].row = rows + i * width;
  }
  return size;
}

ordering::WordRow RowMerge::PartSource::Least(size_t input) const {
  const Input& from = _inputs[input];
  SDB_ASSERT(from.reader);
  return _merge.ItemOf(from.run->pages[from.first_page]);
}

ordering::WordRow RowMerge::PartSource::At(size_t input, size_t row) const {
  const Input& from = _inputs[input];
  Item item{0, from.reader ? from.reader->RowsFrom(row).first
                           : from.piece->Row(from.begin + row)};
  SortKeys().Load(&item, 1, 0);
  return item;
}

RunReader::Cut RowMerge::PartSource::CutPage(const Input& from, size_t page,
                                             uint64_t rows) const {
  const SpilledPage& read = from.run->pages[page];
  const size_t begin =
    _from && page == from.first_page
      ? _merge.RowsBefore(from.number, rows, read, _from->border)
      : 0;
  const size_t end =
    _until && page + 1 == from.end_page
      ? _merge.RowsBefore(from.number, rows, read, _until->border)
      : read.rows;
  return {begin, std::max(begin, end)};
}

size_t RowMerge::PartSource::Load(size_t input, size_t kept, size_t begin,
                                  size_t count, Item* to) {
  Input& from = _inputs[input];
  while (begin == Known(input) && !Ended(input)) {
    from.reader->ReadNext(kept, [&](size_t page, uint64_t rows) {
      const auto cut = CutPage(from, page, rows);
      if (page == from.first_page) {
        from.begin += cut.begin;
      }
      return cut;
    });
  }
  if (begin == Known(input)) {
    return 0;
  }
  const size_t size = RowsFrom(input, begin, count, to);
  _merge.LoadWords(from.piece, from.begin + begin, size, to);
  return size;
}

RowMerge::Scan::Scan(const RowMerge& merge, size_t part)
  : _source{merge, part}, _merge{std::in_place, _source} {}

size_t RowMerge::Scan::Next(std::span<ordering::WordRow> rows) {
  size_t size = 0;
  while (size != rows.size() && (!_given.Empty() || Fetch())) {
    size += Take(rows.subspan(size));
  }
  return size;
}

size_t RowMerge::Scan::Next(RowGatherer& gatherer, duckdb::DataChunk& to) {
  std::array<ordering::WordRow, STANDARD_VECTOR_SIZE> rows;
  const size_t count = Next(rows);
  if (count != 0) {
    duckdb::data_ptr_t* const locations = gatherer.Rows();
    for (size_t i = 0; i < count; ++i) {
      locations[i] = RowAt(rows[i].row);
    }
    gatherer.Gather(count, to);
  }
  return count;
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

size_t RowMerge::Scan::Take(std::span<ordering::WordRow> to) {
  if (_given.count != 0) {
    const size_t size = _source.RowsFrom(
      _given.input, _given.begin, std::min(to.size(), _given.count), to.data());
    _given.begin += size;
    _given.count -= size;
    return size;
  }
  const size_t size = std::min(to.size(), _given.items.size());
  std::copy_n(_given.items.data(), size, to.data());
  _given.items = _given.items.subspan(size);
  return size;
}

}  // namespace irs
