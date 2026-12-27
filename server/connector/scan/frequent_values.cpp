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

#include "connector/scan/frequent_values.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <cmath>
#include <iresearch/common/vector/vector_iterator.hpp>
#include <iresearch/common/vector_size.hpp>
#include <iresearch/search/detail/top_k_heap.hpp>
#include <iresearch/storage/buffer_manager.hpp>
#include <utility>

namespace sdb::connector {
namespace {

uint64_t CountAtLeast(std::span<const uint8_t> counts, uint32_t least) {
  uint64_t count = 0;
  MatchCounts<uint8_t>(
    counts, least, CountedBlock::kMost,
    [&](size_t, uint32_t matched) { count += std::popcount(matched); });
  return count;
}

}  // namespace

FrequentValues::FrequentValues(duckdb::ClientContext& context, uint64_t limit,
                               uint64_t minimum, uint64_t chosen,
                               uint64_t plain, uint32_t workers)
  : _limit{limit},
    _minimum{minimum},
    _memory{duckdb::TemporaryMemoryManager::Get(context).Register(context)},
    _room{_memory->GetReservation() / workers} {
  auto& allocator = duckdb::BufferAllocator::Get(context);
  _workers.reserve(workers);
  for (uint32_t i = 0; i != workers; ++i) {
    _workers.emplace_back(allocator);
  }
  Reserve(chosen / kMostPerSlot + plain);
}

void FrequentValues::Reserve(uint64_t slots) {
  const auto most = _memory->GetReservation() / sizeof(CountedValue);
  slots = std::bit_ceil(
    std::max<uint64_t>(std::min(slots, most), STANDARD_VECTOR_SIZE));
  const auto shift = static_cast<uint32_t>(64 - std::countr_zero(slots));
  if (shift >= _shift) {
    return;
  }
  _shift = shift;
  _slots = std::make_unique<std::atomic<CountedValue*>[]>(slots);
  for (auto& worker : _workers) {
    for (auto* value : worker.values) {
      auto& slot = _slots[value->hash >> _shift];
      value->next = slot.load(std::memory_order_relaxed);
      slot.store(value, std::memory_order_relaxed);
    }
  }
}

void FrequentValues::Add(Worker& worker, duckdb::string_t value,
                         uint64_t count) {
  const auto hash = duckdb::Hash(value);
  auto& slot = _slots[hash >> _shift];
  auto* first = slot.load(std::memory_order_acquire);
  const CountedValue* searched = nullptr;
  CountedValue* added = nullptr;
  for (;;) {
    for (auto* known = first; known != searched; known = known->next) {
      if (known->hash == hash && known->value == value) {
        if (known->count.fetch_add(count, std::memory_order_relaxed) == 1) {
          worker.repeated.push_back(known);
        }
        return;
      }
    }
    searched = first;
    if (!added) {
      added = worker.arena.Make<CountedValue>(
        first, hash, worker.arena.CopyString(value), count);
    }
    added->next = first;
    if (slot.compare_exchange_weak(first, added, std::memory_order_release,
                                   std::memory_order_acquire)) {
      worker.values.push_back(added);
      if (count != 1) {
        worker.repeated.push_back(added);
      }
      return;
    }
  }
}

void FrequentValues::CheckRoom(const Worker& worker, uint64_t added) noexcept {
  const auto values =
    _values.fetch_add(added, std::memory_order_relaxed) + added;
  if (values > kMostPerSlot << (64 - _shift) ||
      worker.arena.AllocationSize() > _room) {
    _gives_up.store(true, std::memory_order_relaxed);
  }
}

uint64_t FrequentValues::Add(uint32_t worker, const duckdb::Vector& values,
                             const duckdb::Vector& counts) {
  auto& own = _workers[worker];
  const auto known = own.values.size();
  const duckdb::VectorIterator<duckdb::string_t> texts{values};
  const duckdb::VectorIterator<int64_t> rows{counts};
  uint64_t nulls = 0;
  for (duckdb::idx_t i = 0; i != texts.size(); ++i) {
    const auto count = rows.GetValueUnsafe(i);
    if (const auto text = texts[i]; text.IsValid()) {
      Add(own, text.GetValue(), count);
    } else {
      nulls += count;
    }
  }
  CheckRoom(own, own.values.size() - known);
  return nulls;
}

void FrequentValues::AddBlock(uint32_t worker, uint32_t seg, uint32_t block,
                              std::span<const uint32_t> counts,
                              EntryList& chosen) {
  SDB_ASSERT(counts.size() % kCountsAlignment == 0);
  auto& own = _workers[worker];
  auto& arena = own.arena;
  const std::span packed{arena.Allocate(counts.size()), counts.size()};
  uint32_t rows = 0;
  uint32_t values = 0;
  for (size_t entry = 0; entry != counts.size(); ++entry) {
    rows += counts[entry];
    values += counts[entry] != 0;
    packed[entry] = std::min(counts[entry], CountedBlock::kMost);
  }
  if (values <= kFewValues) {
    ListEntries<uint8_t>(packed, chosen, 1);
    arena.ShrinkHead(counts.size());
    return;
  }
  const auto least = LeastChosen(packed, values);
  ListEntries<uint8_t>(packed, chosen, least);
  own.blocks.push_back({
    .seg = seg,
    .block = block,
    .counts = packed,
    .weight = std::sqrt(rows),
    .values = values,
    .least_added = least,
  });
  CheckRoom(own, 0);
}

uint32_t FrequentValues::LeastChosen(std::span<const uint8_t> counts,
                                     uint32_t values) const {
  if (_limit == 0 || ChosenAtOnce(_limit, values) == 0) {
    return CountedBlock::kMost;
  }
  uint32_t kth = 1;
  for (uint32_t above = CountedBlock::kMost + 1; above - kth > 1;) {
    const auto middle = (kth + above) / 2;
    (CountAtLeast(counts, middle) >= _limit ? kth : above) = middle;
  }
  const bool many_equal = CountAtLeast(counts, kth) > 2 * _limit;
  return std::min(kth + many_equal, CountedBlock::kMost);
}

uint64_t FrequentValues::LeastToWin() const {
  if (_limit == 0) {
    return _minimum;
  }
  irs::TopKHeap<uint64_t> largest{_limit};
  for (const auto& worker : _workers) {
    for (const auto* value : worker.repeated) {
      const auto count = value->count.load(std::memory_order_relaxed);
      if (!largest.Full() || count > largest.Min()) {
        largest.Push(count);
      }
    }
  }
  if (!largest.Full()) {
    return 0;
  }
  largest.Finalize();
  return largest.Min();
}

void FrequentValues::ListCandidates(uint64_t least) {
  _candidates.clear();
  for (const auto& worker : _workers) {
    for (auto* value : least > 1 ? worker.repeated : worker.values) {
      if (value->count.load(std::memory_order_relaxed) >= least) {
        _candidates.push_back(value);
      }
    }
  }
}

uint32_t FrequentValues::Threshold(const CountedBlock& block) const noexcept {
  static constexpr double kMostLeftOut = CountedBlock::kMost - 1;
  const auto left_out = std::min(_left_out * block.weight, kMostLeftOut);
  return static_cast<uint32_t>(left_out) + 1;
}

bool FrequentValues::SetThresholds() {
  static constexpr size_t kSampledBlocks = 16;
  for (const auto& worker : _workers) {
    _blocks.insert(_blocks.end(), worker.blocks.begin(), worker.blocks.end());
  }
  absl::c_sort(_blocks, [](const CountedBlock& l, const CountedBlock& r) {
    return std::pair{l.seg, l.block} < std::pair{r.seg, r.block};
  });
  double weight = 0;
  uint64_t values = 0;
  for (const auto& block : _blocks) {
    weight += block.weight;
    values += block.values;
  }
  const uint64_t least = _gives_up ? 0 : LeastToWin();
  if (least != 0 && !_blocks.empty()) {
    _left_out = 2.0 / 3.0 * static_cast<double>(least) / weight;
    uint64_t sampled = 0;
    uint64_t frequent = 0;
    for (size_t i = 0; i < _blocks.size();
         i += std::max<size_t>(1, _blocks.size() / kSampledBlocks)) {
      sampled += _blocks[i].values;
      frequent += CountAtLeast(_blocks[i].counts, Threshold(_blocks[i]));
    }
    if (4 * frequent <= sampled) {
      Reserve(values * frequent / sampled / 2);
      return true;
    }
  }
  ListCandidates(0);
  return false;
}

void FrequentValues::ListFrequent(CountedBlock& block,
                                  EntryList& entries) const {
  const auto added = block.least_added;
  block.least_added = std::min(added, Threshold(block));
  ListEntries<uint8_t>(block.counts, entries, block.least_added, added - 1);
}

bool FrequentValues::FindCandidates() {
  uint64_t values = 0;
  uint64_t left_out = 0;
  for (const auto& block : _blocks) {
    values += block.values;
    left_out += block.least_added - 1;
  }
  _unsearched = left_out;
  _least = LeastToWin();
  ListCandidates(_least - std::min(_least, left_out));
  if (_gives_up || _candidates.size() * _blocks.size() > values) {
    ListCandidates(0);
    return false;
  }
  absl::c_sort(_candidates, [](const CountedValue* l, const CountedValue* r) {
    return l->value < r->value;
  });
  return true;
}

void FrequentValues::ListOpen(std::vector<CountedValue*>& open,
                              std::vector<duckdb::string_t>& texts) const {
  const auto left = _unsearched.load(std::memory_order_acquire);
  open.clear();
  texts.clear();
  for (auto* candidate : _candidates) {
    if (candidate->count.load(std::memory_order_relaxed) + left >= _least) {
      open.push_back(candidate);
      texts.push_back(candidate->value);
    }
  }
}

void FrequentValues::AddFound(const CountedBlock& block,
                              std::span<CountedValue* const> open,
                              std::span<const uint32_t> entries) {
  for (size_t i = 0; i != open.size(); ++i) {
    const auto count = block.counts[entries[i]];
    if (entries[i] != 0 && count < block.least_added) {
      open[i]->count.fetch_add(count, std::memory_order_relaxed);
    }
  }
  _unsearched.fetch_sub(block.least_added - 1, std::memory_order_release);
}

}  // namespace sdb::connector
