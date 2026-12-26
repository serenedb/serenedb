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

#include "iresearch/common/sorting/presorted_merge.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>
#include <functional>
#include <iterator>
#include <span>
#include <utility>

#include "iresearch/common/allocator.hpp"
#include "iresearch/common/helper.hpp"
#include "iresearch/common/vector/flat_vector.hpp"

namespace duckdb {
namespace {

constexpr idx_t SAMPLES_PER_PARTITION = 4;

using StringCompare = string_t::StringComparisonOperators;

bool Before(const string_t& key, idx_t input, idx_t row,
            const PresortedKeyRow& b) {
  const auto cmp = StringCompare::Compare(key, string_t{b.key});
  if (cmp != 0) {
    return cmp < 0;
  }
  return input != b.input ? input < b.input : row < b.row;
}

bool Before(const PresortedKeyRow& a, const PresortedKeyRow& b) {
  return Before(string_t{a.key}, a.input, a.row, b);
}

void InitializeKeys(DataChunk& keys, idx_t capacity) {
  const std::array<LogicalType, 1> types{LogicalType::BLOB};
  keys.Initialize(Allocator::DefaultAllocator(), types, capacity);
}

idx_t NonEmptyInputs(std::span<const idx_t> begins,
                     std::span<const idx_t> ends) {
  D_ASSERT(begins.size() == ends.size());
  idx_t count = 0;
  for (idx_t i = 0; i < begins.size(); i++) {
    count += begins[i] != ends[i];
  }
  return count;
}

void Append(std::vector<PresortedRun>& runs, idx_t input, idx_t begin,
            idx_t count) {
  if (!runs.empty() && runs.back().input == input) {
    D_ASSERT(runs.back().begin + runs.back().count == begin);
    runs.back().count += count;
    return;
  }
  runs.push_back({input, begin, count});
}

}  // namespace

PresortedKeyEncoder::PresortedKeyEncoder(
  const std::vector<LogicalType>& types,
  const std::vector<OrderModifiers>& modifiers_p)
  : modifiers(modifiers_p) {
  chunk.Initialize(Allocator::DefaultAllocator(), types);
  InitializeKeys(row_key, 1);
}

void PresortedKeyEncoder::Load(PresortedMergeReader& reader, idx_t begin,
                               idx_t count, DataChunk& keys) {
  chunk.Reset();
  reader.Read(begin, count, chunk);
  keys.Reset();
  CreateSortKeyHelpers::CreateSortKey(chunk, modifiers, keys.data[0]);
}

string_t PresortedKeyEncoder::Encode(PresortedMergeReader& reader, idx_t row) {
  Load(reader, row, 1, row_key);
  return FlatVector::GetData<string_t>(row_key.data[0])[0];
}

PresortedMergeState::PresortedMergeState(
  std::span<const std::shared_ptr<PresortedMergeInput>> inputs,
  std::span<const idx_t> begins, std::span<const idx_t> ends,
  const std::vector<LogicalType>& types,
  const std::vector<OrderModifiers>& modifiers)
  : cursors(NonEmptyInputs(begins, ends)),
    encoder(types, modifiers),
    done(cursors.empty()) {
  auto cursor = cursors.begin();
  for (idx_t i = 0; i < inputs.size(); i++) {
    if (begins[i] == ends[i]) {
      continue;
    }
    cursor->input = i;
    cursor->next = begins[i];
    cursor->end = ends[i];
    cursor->reader = inputs[i]->CreateReader();
    InitializeKeys(cursor->keys,
                   std::min<idx_t>(STANDARD_VECTOR_SIZE, ends[i] - begins[i]));
    ++cursor;
  }
}

void PresortedMergeState::Merge(std::vector<PresortedRun>& runs,
                                idx_t max_runs) {
  if (done) {
    return;
  }
  const auto before = [this](idx_t a, idx_t b) { return HeadBefore(a, b); };
  if (!started) {
    started = true;
    for (auto& cursor : cursors) {
      Load(cursor);
    }
    tree.Build(cursors.size(), std::identity{}, before);
    last = cursors.size();
  }
  while (!cursors[tree.winner].done && runs.size() < max_runs) {
    const auto current = tree.winner;
    auto& cursor = cursors[current];
    const auto begin = cursor.HeadRow();
    const auto end = current == last ? RunEnd(cursor, RunnerUp()) : begin + 1;
    Append(runs, cursor.input, begin, end - begin);
    Advance(cursor, end);
    tree.Replay(tree.winner, before);
    last = current;
  }
  done = cursors[tree.winner].done;
}

void PresortedMergeState::Load(PresortedCursor& cursor) {
  if (cursor.next == cursor.end) {
    cursor.done = true;
    return;
  }
  const auto count =
    std::min<idx_t>(STANDARD_VECTOR_SIZE, cursor.end - cursor.next);
  encoder.Load(*cursor.reader, cursor.next, count, cursor.keys);
  cursor.data = FlatVector::GetData<string_t>(cursor.keys.data[0]);
  cursor.window_begin = cursor.next;
  cursor.size = count;
  cursor.at = 0;
  cursor.next += count;
  D_ASSERT(absl::c_is_sorted(std::span(cursor.data, count)));
}

void PresortedMergeState::Advance(PresortedCursor& cursor, idx_t end) {
  if (end < cursor.WindowEnd()) {
    cursor.at = end - cursor.window_begin;
    return;
  }
  cursor.next = end;
  Load(cursor);
}

bool PresortedMergeState::HeadBefore(idx_t a, idx_t b) const {
  const auto& ca = cursors[a];
  const auto& cb = cursors[b];
  if (ca.done || cb.done) {
    return !ca.done;
  }
  const auto cmp = StringCompare::Compare(ca.Head(), cb.Head());
  return cmp < 0 || (cmp == 0 && ca.input < cb.input);
}

idx_t PresortedMergeState::RunnerUp() const {
  auto best = cursors.size();
  for (auto node = tree.Match(tree.winner); node != 0; node >>= 1) {
    if (best == cursors.size() || HeadBefore(tree.losers[node], best)) {
      best = tree.losers[node];
    }
  }
  return best;
}

idx_t PresortedMergeState::RunEnd(PresortedCursor& cursor, idx_t rival) {
  if (rival == cursors.size() || cursors[rival].done) {
    return cursor.end;
  }
  const auto& limit = cursors[rival].Head();
  const bool ties_first = cursor.input < cursors[rival].input;
  const auto before = [&](const string_t& key) {
    const auto cmp = StringCompare::Compare(key, limit);
    return cmp < 0 || (cmp == 0 && ties_first);
  };
  if (cursor.at + 1 < cursor.size && !before(cursor.data[cursor.at + 1])) {
    return cursor.HeadRow() + 1;
  }
  if (!before(cursor.data[cursor.size - 1])) {
    idx_t lo = cursor.at + 2;
    idx_t hi = cursor.size - 1;
    while (lo < hi) {
      const auto mid = lo + (hi - lo) / 2;
      if (before(cursor.data[mid])) {
        lo = mid + 1;
      } else {
        hi = mid;
      }
    }
    return cursor.window_begin + lo;
  }
  idx_t known = cursor.WindowEnd();
  idx_t hi = cursor.end;
  for (idx_t step = STANDARD_VECTOR_SIZE; known < cursor.end; step *= 2) {
    const auto probe = std::min(known + step - 1, cursor.end - 1);
    if (!before(encoder.Encode(*cursor.reader, probe))) {
      hi = probe;
      break;
    }
    known = probe + 1;
  }
  while (hi - known > STANDARD_VECTOR_SIZE) {
    const auto mid = known + (hi - known) / 2;
    if (before(encoder.Encode(*cursor.reader, mid))) {
      known = mid + 1;
    } else {
      hi = mid;
    }
  }
  return known;
}

PresortedMerge::PresortedMerge(
  std::vector<LogicalType> key_types_p, std::vector<OrderModifiers> modifiers_p,
  std::vector<std::shared_ptr<PresortedMergeInput>> inputs_p)
  : key_types(std::move(key_types_p)),
    modifiers(std::move(modifiers_p)),
    inputs(std::move(inputs_p)) {
  D_ASSERT(key_types.size() == modifiers.size());
}

PresortedPartitionState PresortedMerge::BeginPartition(
  idx_t max_partitions) const {
  idx_t total = 0;
  for (const auto& input : inputs) {
    total += input->Count();
  }
  return {
    .max_partitions = max_partitions,
    .sampling = max_partitions > 1 && total != 0,
    .readers =
      std::vector<std::unique_ptr<PresortedMergeReader>>(inputs.size()),
    .sampled = std::vector<std::vector<PresortedKeyRow>>(inputs.size()),
  };
}

void PresortedMerge::Sample(PresortedPartitionState& state, idx_t input) const {
  const auto count = inputs[input]->Count();
  if (!state.sampling || count == 0) {
    return;
  }
  PresortedKeyEncoder encoder(key_types, modifiers);
  auto& reader = state.readers[input];
  reader = inputs[input]->CreateReader();
  const auto samples =
    std::min(state.max_partitions * SAMPLES_PER_PARTITION, count);
  auto& sampled = state.sampled[input];
  for (idx_t s = 0; s < samples; s++) {
    const auto row = (2 * s + 1) * count / (2 * samples);
    sampled.push_back(
      {std::string{encoder.Encode(*reader, row).AsView()}, input, row});
  }
}

void PresortedMerge::Split(PresortedPartitionState& state) const {
  if (!state.sampling) {
    return;
  }
  idx_t total = 0;
  std::vector<std::reference_wrapper<const PresortedKeyRow>> samples;
  for (idx_t i = 0; i < inputs.size(); i++) {
    total += inputs[i]->Count();
    samples.insert(samples.end(), state.sampled[i].begin(),
                   state.sampled[i].end());
  }
  std::sort(samples.begin(), samples.end(),
            [](const PresortedKeyRow& a, const PresortedKeyRow& b) {
              return Before(a, b);
            });
  const auto step =
    static_cast<double>(total) / static_cast<double>(state.max_partitions);
  auto next = step;
  double weight = 0;
  for (const PresortedKeyRow& sample : samples) {
    weight += static_cast<double>(inputs[sample.input]->Count()) /
              static_cast<double>(state.sampled[sample.input].size());
    if (weight < next || state.splits.size() + 1 == state.max_partitions) {
      continue;
    }
    next += step;
    state.splits.push_back(sample);
  }
  state.located.assign(state.splits.size(),
                       std::vector<idx_t>(inputs.size(), 0));
}

void PresortedMerge::Locate(PresortedPartitionState& state, idx_t input) const {
  auto& reader = state.readers[input];
  if (!reader) {
    return;
  }
  PresortedKeyEncoder encoder(key_types, modifiers);
  const auto& own = state.sampled[input];
  idx_t lo = 0;
  for (idx_t s = 0; s < state.splits.size(); s++) {
    const PresortedKeyRow& split = state.splits[s];
    const auto before = [&](const PresortedKeyRow& row) {
      return Before(row, split);
    };
    const auto first = std::partition_point(own.begin(), own.end(), before);
    if (first != own.begin()) {
      lo = std::max(lo, std::prev(first)->row + 1);
    }
    auto hi = first != own.end() ? first->row : inputs[input]->Count();
    while (lo < hi) {
      const auto mid = lo + (hi - lo) / 2;
      if (Before(encoder.Encode(*reader, mid), input, mid, split)) {
        lo = mid + 1;
      } else {
        hi = mid;
      }
    }
    state.located[s][input] = lo;
  }
  reader.reset();
}

void PresortedMerge::EndPartition(PresortedPartitionState& state) {
  bounds.clear();
  bounds.emplace_back(inputs.size(), 0);
  for (auto& positions : state.located) {
    bounds.push_back(std::move(positions));
  }
  std::vector<idx_t> last(inputs.size());
  for (idx_t i = 0; i < inputs.size(); i++) {
    last[i] = inputs[i]->Count();
  }
  bounds.push_back(std::move(last));
}

idx_t PresortedMerge::PartitionCount() const {
  D_ASSERT(!bounds.empty());
  return bounds.size() - 1;
}

idx_t PresortedMerge::PartitionBegin(idx_t partition, idx_t input) const {
  return bounds[partition][input];
}

PresortedMergeState PresortedMerge::BeginMerge(idx_t partition) const {
  return PresortedMergeState(inputs, bounds[partition], bounds[partition + 1],
                             key_types, modifiers);
}

}  // namespace duckdb
