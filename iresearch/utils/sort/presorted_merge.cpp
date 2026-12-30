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

#include "iresearch/utils/sort/presorted_merge.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <utility>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/math/lower_bound.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/memory/tracked.hpp"

namespace irs {
namespace {

static_assert(STANDARD_VECTOR_SIZE <= KeyChunk::kRows);

constexpr uint64_t kSamplesPerPartition = 4;

void ReadKeys(const KeyLayout& layout, PresortedMergeReader& reader,
              uint64_t begin, uint64_t count, duckdb::DataChunk& rows,
              KeyChunk& to) {
  rows.Reset();
  reader.Read(begin, count, rows);
  layout.Append(to, rows);
}

std::vector<KeyRange> RangesOf(
  std::span<const duckdb::LogicalType> types,
  std::span<const duckdb::OrderModifiers> modifiers,
  std::span<const std::shared_ptr<PresortedMergeInput>> inputs) {
  std::vector<KeyRange> ranges(modifiers.size());
  for (const auto& input : inputs) {
    if (input->Count() == 0) {
      continue;
    }
    for (size_t column = 0; column < ranges.size(); ++column) {
      ranges[column].Add(
        input->Range(column, types[column], modifiers[column]));
    }
  }
  return ranges;
}

}  // namespace

PresortedMergeState::Source::Source(
  const KeyLayout& layout,
  std::span<const std::shared_ptr<PresortedMergeInput>> inputs,
  std::span<const uint64_t> begins, std::span<const uint64_t> ends)
  : _layout{layout} {
  _rows.Initialize(duckdb::Allocator::DefaultAllocator(), layout.Types());
  for (size_t input = 0; input < inputs.size(); ++input) {
    if (begins[input] != ends[input]) {
      _cursors.push_back({
        .input = input,
        .begin = begins[input],
        .end = ends[input],
        .reader = inputs[input]->CreateReader(),
        .probe = nullptr,
        .chunks = {},
      });
    }
  }
}

const KeyChunk* PresortedMergeState::Source::Held(const Cursor& cursor,
                                                  uint64_t row) {
  const auto held = absl::c_find_if(
    cursor.chunks, [&](const auto& chunk) { return chunk->Holds(row); });
  return held == cursor.chunks.end() ? nullptr : held->get();
}

size_t PresortedMergeState::Source::HeldEnd(size_t input, size_t row) const {
  const Cursor& cursor = _cursors[input];
  uint64_t end = cursor.begin + row;
  for (const auto& chunk : cursor.chunks) {
    end = chunk->Holds(end) ? chunk->End() : end;
  }
  return end - cursor.begin;
}

ordering::WordRow PresortedMergeState::Source::At(size_t input, size_t row) {
  Cursor& cursor = _cursors[input];
  const uint64_t at = cursor.begin + row;
  if (const KeyChunk* const chunk = Held(cursor, at)) {
    return chunk->Item(at - chunk->First());
  }
  if (!cursor.probe) {
    cursor.probe = _layout.MakeChunk(1);
  }
  cursor.probe->Restart(cursor.input, at);
  ReadKeys(_layout, *cursor.reader, at, 1, _rows, *cursor.probe);
  return cursor.probe->Item(0);
}

std::optional<KeyBorder> PresortedMergeState::Source::Ahead(size_t input,
                                                            size_t begin,
                                                            size_t row) {
  Cursor& cursor = _cursors[input];
  const uint64_t kept = cursor.begin + begin;
  const auto chunk_at = [&](uint64_t first) -> const KeyChunk& {
    const KeyChunk* const held = Held(cursor, first);
    return held ? *held : ReadChunk(cursor, kept, first);
  };
  const uint64_t wanted = cursor.begin + row;
  const KeyChunk* chunk = &chunk_at(kept);
  if (wanted >= chunk->End() && chunk->End() != cursor.end) {
    chunk = &chunk_at(chunk->End());
  }
  if (wanted >= chunk->End() && chunk->End() == cursor.end) {
    return std::nullopt;
  }
  const uint64_t last = std::min(wanted, chunk->End() - 1);
  return KeyBorder{chunk->Item(last - chunk->First()), input,
                   last - cursor.begin};
}

size_t PresortedMergeState::Source::Load(size_t input, size_t kept,
                                         size_t begin, size_t count, Item* to) {
  Cursor& cursor = _cursors[input];
  const uint64_t row = cursor.begin + begin;
  if (row == cursor.end) {
    return 0;
  }
  const KeyChunk* const held = Held(cursor, row);
  const KeyChunk& chunk =
    held ? *held : ReadChunk(cursor, cursor.begin + kept, row);
  const size_t first = row - chunk.First();
  const size_t size = std::min(count, chunk.Rows() - first);
  for (size_t i = 0; i < size; ++i) {
    to[i] = chunk.Item(first + i);
  }
  return size;
}

const KeyChunk& PresortedMergeState::Source::ReadChunk(Cursor& cursor,
                                                       uint64_t kept,
                                                       uint64_t row) {
  SDB_ASSERT(cursor.chunks.empty() || cursor.chunks.back()->End() <= row);
  const uint64_t count =
    std::min(PresortedMerge::kRowsPerRead, cursor.end - row);
  std::unique_ptr<KeyChunk> chunk;
  while (!cursor.chunks.empty() && cursor.chunks.front()->End() <= kept) {
    chunk = std::move(cursor.chunks.front());
    cursor.chunks.erase(cursor.chunks.begin());
  }
  if (!chunk) {
    chunk = _layout.MakeChunk(count);
  }
  chunk->Restart(cursor.input, row);
  ReadKeys(_layout, *cursor.reader, row, count, _rows, *chunk);
  return *cursor.chunks.emplace_back(std::move(chunk));
}

PresortedMergeState::PresortedMergeState(
  const KeyLayout& layout,
  std::span<const std::shared_ptr<PresortedMergeInput>> inputs,
  std::span<const uint64_t> begins, std::span<const uint64_t> ends)
  : _source{layout, inputs, begins, ends},
    _next_rows{begins.begin(), begins.end()},
    _done{_source.Inputs() == 0} {}

void PresortedMergeState::Merge(std::vector<PresortedRun>& runs,
                                uint64_t max_runs) {
  if (_done) {
    return;
  }
  if (!_merge) {
    _merge.emplace(_source, _buffers);
    _next = _merge->Next();
  }
  while (!_next.Empty()) {
    if (_next.count != 0) {
      const auto& cursor = _source.CursorOf(_next.input);
      SDB_ASSERT(cursor.begin + _next.begin == _next_rows[cursor.input]);
      if (!Append(runs, max_runs, cursor.input, _next.count)) {
        return;
      }
    } else {
      size_t taken = 0;
      for (const auto& item : _next.items) {
        if (!Append(runs, max_runs, KeyChunk::Of(item.row).Input(), 1)) {
          _next.items = _next.items.subspan(taken);
          return;
        }
        ++taken;
      }
    }
    _next = _merge->Next();
  }
  _done = true;
}

bool PresortedMergeState::Append(std::vector<PresortedRun>& runs,
                                 uint64_t max_runs, uint64_t input,
                                 uint64_t count) {
  uint64_t& row = _next_rows[input];
  if (!runs.empty() && runs.back().input == input) {
    SDB_ASSERT(runs.back().begin + runs.back().count == row);
    runs.back().count += count;
  } else if (runs.size() < max_runs) {
    runs.push_back({input, row, count});
  } else {
    return false;
  }
  row += count;
  return true;
}

PresortedMerge::PresortedMerge(
  const std::vector<duckdb::LogicalType>& types,
  const std::vector<duckdb::OrderModifiers>& modifiers,
  std::vector<std::shared_ptr<PresortedMergeInput>> inputs)
  : _inputs{std::move(inputs)},
    _layout{types, modifiers, RangesOf(types, modifiers, _inputs)} {
  SDB_ASSERT(_layout.Types().size() == modifiers.size());
}

PresortedPartitionState PresortedMerge::BeginPartition(
  uint64_t max_partitions) const {
  const bool has_rows =
    absl::c_any_of(_inputs, [](const auto& input) { return input->Count(); });
  return {
    .max_partitions = max_partitions,
    .sampling = max_partitions > 1 && has_rows,
    .readers =
      std::vector<std::unique_ptr<PresortedMergeReader>>(_inputs.size()),
    .samples = std::vector<PresortedSamples>(_inputs.size()),
    .splits = {},
    .located = {},
  };
}

void PresortedMerge::Sample(PresortedPartitionState& state,
                            size_t input) const {
  const uint64_t count = _inputs[input]->Count();
  if (!state.sampling || count == 0) {
    return;
  }
  auto& reader = state.readers[input];
  reader = _inputs[input]->CreateReader();
  const uint64_t size =
    std::min(state.max_partitions * kSamplesPerPartition, count);
  auto& samples = state.samples[input];
  samples.rows.reserve(size);
  duckdb::DataChunk rows;
  rows.Initialize(duckdb::Allocator::DefaultAllocator(), _layout.Types(), 1);
  for (uint64_t i = 0; i < size; ++i) {
    const uint64_t row = (2 * i + 1) * count / (2 * size);
    if (i % KeyChunk::kRows == 0) {
      samples.keys.push_back(
        _layout.MakeChunk(std::min<size_t>(size - i, KeyChunk::kRows)));
    }
    ReadKeys(_layout, *reader, row, 1, rows, *samples.keys.back());
    samples.rows.push_back(row);
  }
}

void PresortedMerge::Split(PresortedPartitionState& state) const {
  if (!state.sampling) {
    return;
  }
  size_t taken = 0;
  for (const auto& samples : state.samples) {
    taken += samples.rows.size();
  }
  std::vector<ordering::Sample<ordering::WordRow>> all;
  all.reserve(taken);
  for (size_t input = 0; input < _inputs.size(); ++input) {
    const auto& samples = state.samples[input];
    const size_t size = samples.rows.size();
    for (size_t i = 0; i < size; ++i) {
      all.push_back({samples.At(input, i), _inputs[input]->Count() / size});
    }
  }
  state.splits = ordering::ChooseBorders<ordering::WordRow>(
    all, state.max_partitions, _layout.SortKeys().LessFrom(0));
  state.located.assign(state.splits.size(),
                       TrackedVector<uint64_t>(_inputs.size(), 0));
}

void PresortedMerge::Locate(PresortedPartitionState& state,
                            size_t input) const {
  auto& reader = state.readers[input];
  if (!reader) {
    return;
  }
  const auto before = ordering::BorderOrder(_layout.SortKeys().LessFrom(0));
  const auto& samples = state.samples[input];
  const auto probe = _layout.MakeChunk(1);
  duckdb::DataChunk rows;
  rows.Initialize(duckdb::Allocator::DefaultAllocator(), _layout.Types(), 1);
  uint64_t low = 0;
  size_t passed = 0;
  for (size_t i = 0; i < state.splits.size(); ++i) {
    const auto& split = state.splits[i];
    while (passed < samples.rows.size() &&
           before(samples.At(input, passed), split)) {
      low = std::max(low, samples.rows[passed] + 1);
      ++passed;
    }
    const uint64_t high = passed < samples.rows.size()
                            ? samples.rows[passed]
                            : _inputs[input]->Count();
    low = PartitionIndex(low, high, [&](uint64_t row) {
      probe->Restart(input, row);
      ReadKeys(_layout, *reader, row, 1, rows, *probe);
      return before(KeyBorder{probe->Item(0), input, row}, split);
    });
    state.located[i][input] = low;
  }
  reader.reset();
}

void PresortedMerge::EndPartition(PresortedPartitionState& state) {
  _bounds.clear();
  _bounds.emplace_back(_inputs.size(), 0);
  for (auto& positions : state.located) {
    _bounds.push_back(std::move(positions));
  }
  auto& last = _bounds.emplace_back();
  last.reserve(_inputs.size());
  for (const auto& input : _inputs) {
    last.push_back(input->Count());
  }
}

uint64_t PresortedMerge::PartitionCount() const {
  SDB_ASSERT(!_bounds.empty());
  return _bounds.size() - 1;
}

PresortedMergeState PresortedMerge::BeginMerge(size_t partition) const {
  return PresortedMergeState{_layout, _inputs, _bounds[partition],
                             _bounds[partition + 1]};
}

}  // namespace irs
