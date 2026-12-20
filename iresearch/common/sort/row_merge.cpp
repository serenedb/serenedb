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

#include <algorithm>
#include <cmath>
#include <iterator>
#include <utility>

#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/default_init_allocator.hpp"
#include "iresearch/utils/lower_bound.hpp"
#include "iresearch/utils/math_utils.hpp"
#include "iresearch/utils/ordering/select.hpp"
#include "iresearch/utils/ordering/tuning.hpp"

namespace irs {
namespace {

std::unique_ptr<duckdb::data_t[]> KeepRow(const RowFormat& format,
                                          ordering::WordRow& row) {
  RowCopier copier{format};
  auto kept = std::make_unique_for_overwrite<duckdb::data_t[]>(
    format.Width() + copier.HeapBytes({&row, 1}));
  auto* const heap = kept.get() + format.Width();
  copier.Copy({&row, 1}, kept.get(), heap, reinterpret_cast<uintptr_t>(heap));
  row.row = reinterpret_cast<uintptr_t>(kept.get());
  return kept;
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
  for (const auto& piece : pieces) {
    add(piece->ranges);
  }
  for (const auto& run : runs) {
    add(run->ranges);
  }
  return ranges;
}

RowMerge::RowMerge(duckdb::ClientContext& context, const RowFormat& format,
                   SortedPieces pieces, SpilledRuns runs, MergeParts parts,
                   size_t fewest)
  : _context{context},
    _allocator{duckdb::BufferAllocator::Get(context)},
    _format{format},
    _pieces{std::move(pieces)},
    _runs{std::move(runs)},
    _ranges{RangesOf(format.Columns().Keys().size(), _pieces, _runs)},
    _plan{format.PlanFor(_ranges)},
    _exact_rows{parts.exact_rows},
    _fewest{fewest} {
  for (const auto& piece : _pieces) {
    _rows += piece->size;
  }
  for (const auto& run : _runs) {
    _rows += run->size;
  }
  const auto less = _plan.SortKeys().LessFrom(0);
  const auto step_of = [&](size_t samples) {
    return std::max<size_t>(_rows / samples, 1);
  };
  if (_exact_rows != 0) {
    _parts = std::max<size_t>(math::DivCeil64(_rows, _exact_rows), 1);
    if (_parts > 1) {
      const size_t step = step_of(_parts * ordering::tuning::kExactSamples);
      _samples = SamplesEvery(step);
      ordering::RankSamples(std::span{_samples}, less);
      _rank_error = RankError(step);
    }
  } else if (parts.count > 1) {
    auto samples =
      SamplesEvery(step_of(parts.count * ordering::tuning::kMergeSamples));
    _borders = ordering::ChooseBorders<Item>(samples, parts.count, less);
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

std::vector<RowMerge::Sample> RowMerge::SamplesEvery(size_t step) const {
  std::vector<Sample> samples;
  samples.reserve(_rows / step + _pieces.size() + _runs.size());
  for (size_t input = 0; input < _pieces.size(); ++input) {
    const SortedPiece& piece = *_pieces[input];
    for (size_t row = math::SpreadPosition(input, step); row < piece.size;
         row += step) {
      const uint64_t at = piece.Row(row);
      __builtin_prefetch(RowAt(at));
      samples.push_back({{{0, at}, input, row}, step});
    }
  }
  for (size_t i = 0; i < _runs.size(); ++i) {
    size_t counted = 0;
    for (const SpilledPage& page : _runs[i]->pages) {
      const size_t middle = page.first + std::max(page.rows, step) / 2;
      if (middle >= counted + step) {
        const auto at = reinterpret_cast<uintptr_t>(page.first_row.get());
        samples.push_back(
          {{{0, at}, _pieces.size() + i, page.first}, middle - counted});
        counted = middle;
      }
    }
  }
  LoadKeys(std::span{samples},
           [](Sample& sample) -> Item& { return sample.border.item; });
  return samples;
}

size_t RowMerge::RankError(size_t step) const {
  const auto square = [](size_t rows) {
    return static_cast<double>(rows) * static_cast<double>(rows);
  };
  double squares = static_cast<double>(_pieces.size()) * square(step);
  for (const auto& run : _runs) {
    squares += square(std::max(step, run->size / run->pages.size()));
  }
  return static_cast<size_t>(std::sqrt(squares / 3)) + 1;
}

const RowMerge::Edge* RowMerge::EdgeBefore(size_t part) const {
  if (part == 0 || part == _parts) {
    return nullptr;
  }
  SharedEdge& shared = _edges[part - 1];
  const absl::MutexLock lock{&shared.mutex};
  if (!shared.edge) {
    if (_exact_rows != 0) {
      shared.edge = ExactEdge(part * _exact_rows);
    } else {
      const Border& border = _borders[part - 1];
      shared.edge = Edge{border, RowsBefore(border), nullptr};
    }
  }
  return &*shared.edge;
}

RowMerge::Edge RowMerge::ExactEdge(size_t rank) const {
  const auto sum = [](const RowCounts& rows) {
    return absl::c_accumulate(rows, size_t{0});
  };
  HeldPages pages{_context, _allocator, _format};

  RowCounts low;
  size_t first = 0;
  size_t near = rank;
  do {
    near -= std::min(near, _rank_error);
    low = RowsNear(near, pages);
    first = sum(low);
    near -= std::min(near, first - std::min(first, rank));
  } while (first > rank);

  RowCounts high;
  size_t end = 0;
  near = rank;
  do {
    near += _rank_error;
    high = RowsNear(near, pages);
    end = sum(high);
    near += rank - std::min(rank, end);
  } while (end <= rank);

  std::vector<Border> rows = RowsBetween(low, high, pages);
  const size_t nth = rank - first;
  ordering::Select(rows.data(), rows.size(), nth,
                   ordering::BorderOrder(_plan.SortKeys().LessFrom(0)));
  Edge edge{rows[nth], std::move(low), nullptr};
  for (size_t i = 0; i < nth; ++i) {
    ++edge.rows[rows[i].input];
  }
  if (edge.border.input >= _pieces.size()) {
    edge.kept = KeepRow(_format, edge.border.item);
  }
  return edge;
}

std::vector<RowMerge::Border> RowMerge::RowsBetween(const RowCounts& begins,
                                                    const RowCounts& ends,
                                                    HeldPages& pages) const {
  const size_t width = _format.Width();
  std::vector<Border> rows;
  rows.reserve(absl::c_accumulate(ends, size_t{0}) -
               absl::c_accumulate(begins, size_t{0}));
  for (size_t input = 0; input < _pieces.size(); ++input) {
    for (size_t row = begins[input]; row < ends[input]; ++row) {
      const uint64_t at = _pieces[input]->Row(row);
      __builtin_prefetch(RowAt(at));
      rows.push_back({{0, at}, input, row});
    }
  }
  for (size_t i = 0; i < _runs.size(); ++i) {
    const SpilledRun& run = *_runs[i];
    const size_t input = _pieces.size() + i;
    for (size_t row = begins[input]; row < ends[input];) {
      const size_t number = run.PageOf(row);
      const SpilledPage& page = run.pages[number];
      const size_t end = std::min(ends[input], page.first + page.rows);
      const uint64_t first = pages.Rows(run, number);
      for (; row < end; ++row) {
        rows.push_back({{0, first + (row - page.first) * width}, input, row});
      }
    }
  }
  LoadKeys(std::span{rows}, [](Border& row) -> Item& { return row.item; });
  return rows;
}

RowMerge::RowCounts RowMerge::RowsNear(size_t rank, HeldPages& pages) const {
  if (rank == 0 || (_samples.empty() && rank < _rows)) {
    return RowCounts(_pieces.size() + _runs.size(), 0);
  }
  if (rank >= _rows) {
    RowCounts rows;
    rows.reserve(_pieces.size() + _runs.size());
    for (const auto& piece : _pieces) {
      rows.push_back(piece->size);
    }
    for (const auto& run : _runs) {
      rows.push_back(run->size);
    }
    return rows;
  }
  const auto after = absl::c_upper_bound(
    _samples, rank,
    [](size_t rank, const Sample& sample) { return rank < sample.before; });
  return RowsBefore(std::prev(after)->border, pages);
}

bool RowMerge::IsBefore(const Border& row, const Border& border) const {
  return ordering::BorderOrder(_plan.SortKeys().LessFrom(0))(row, border);
}

RowMerge::RowCounts RowMerge::RowsBefore(const Border& border) const {
  struct Search {
    size_t piece;
    size_t low;
    size_t high;

    size_t Middle() const { return low + (high - low) / 2; }
  };
  RowCounts rows(_pieces.size());
  std::vector<Search> open;
  open.reserve(_pieces.size());
  for (size_t piece = 0; piece < _pieces.size(); ++piece) {
    open.push_back({piece, 0, _pieces[piece]->size});
  }
  ScratchVector<Item> items(open.size());
  const Keys keys = _plan.SortKeys();
  while (!open.empty()) {
    for (size_t i = 0; i < open.size(); ++i) {
      items[i].row = _pieces[open[i].piece]->Row(open[i].Middle());
    }
    keys.Load(items.data(), open.size(), 0);
    size_t left = 0;
    for (size_t i = 0; i < open.size(); ++i) {
      Search search = open[i];
      if (IsBefore({items[i], search.piece, search.Middle()}, border)) {
        search.low = search.Middle() + 1;
      } else {
        search.high = search.Middle();
      }
      if (search.low == search.high) {
        rows[search.piece] = search.low;
      } else {
        __builtin_prefetch(RowAt(_pieces[search.piece]->Row(search.Middle())));
        open[left++] = search;
      }
    }
    open.resize(left);
  }
  return rows;
}

RowMerge::RowCounts RowMerge::RowsBefore(const Border& border,
                                         HeldPages& pages) const {
  RowCounts rows = RowsBefore(border);
  rows.reserve(_pieces.size() + _runs.size());
  for (const auto& run : _runs) {
    const size_t input = rows.size();
    const size_t before = PagesBefore(*run, input, border);
    if (before == 0) {
      rows.push_back(0);
      continue;
    }
    const SpilledPage& page = run->pages[before - 1];
    rows.push_back(page.first + RowsBefore(input, pages.Rows(*run, before - 1),
                                           page, border));
  }
  return rows;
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
    const SortedPiece& piece = *merge._pieces[i];
    const size_t begin = _from ? _from->rows[i] : 0;
    const size_t end = _until ? _until->rows[i] : piece.size;
    _first += begin;
    if (begin < end) {
      _inputs.push_back(
        {.number = i, .size = end - begin, .piece = &piece, .begin = begin});
    }
  }
  for (size_t i = 0; i < merge._runs.size(); ++i) {
    const SpilledRun& run = *merge._runs[i];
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
        .run = &run,
        .first_page = first,
        .end_page = end,
        .reader = std::make_unique<RunReader>(merge._context, merge._allocator,
                                              merge._format, run, first, end),
      });
    }
  }
}

void RowMerge::PartSource::Recycle() {
  for (Input& input : _inputs) {
    if (input.reader) {
      input.reader->Recycle();
    }
  }
}

size_t RowMerge::PartSource::RowsFrom(size_t input, size_t begin, size_t count,
                                      Item* to) const {
  constexpr size_t kLine = 64;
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
  const size_t size = std::min(count, from.size - begin);
  const size_t first = from.begin + begin;
  for (size_t i = 0; i < size; ++i) {
    to[i].row = piece.Row(first + i);
  }
  if (piece.order) {
    for (size_t i = 0; i < size; ++i) {
      for (size_t at = 0; at < width; at += kLine) {
        __builtin_prefetch(RowAt(to[i].row) + at);
      }
    }
  }
  return size;
}

ordering::WordRow RowMerge::PartSource::Least(size_t input) const {
  const Input& from = _inputs[input];
  return from.reader ? _merge.ItemOf(from.run->pages[from.first_page])
                     : At(input, 0);
}

ordering::WordRow RowMerge::PartSource::At(size_t input, size_t row) const {
  Item item;
  RowsFrom(input, row, 1, &item);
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
      return CutPage(from, page, rows);
    });
  }
  if (begin == Known(input)) {
    return 0;
  }
  const size_t size = RowsFrom(input, begin, count, to);
  SortKeys().Load(to, size, 0);
  return size;
}

RowMerge::Scan::Scan(const RowMerge& merge, size_t part)
  : _source{merge, part} {
  if (_source.Inputs() != 0) {
    _merge.emplace(_source, merge._fewest);
  }
}

size_t RowMerge::Scan::Next(std::span<ordering::WordRow> rows) {
  _source.Recycle();
  size_t size = 0;
  while (size != rows.size() && (!_given.Empty() || Fetch())) {
    size += Take(rows.subspan(size));
  }
  return size;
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
