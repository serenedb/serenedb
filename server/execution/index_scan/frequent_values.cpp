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

#include "server/execution/index_scan/frequent_values.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <memory>
#include <utility>

#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/utils/sort/top_k.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/size.hpp"

namespace sdb::connector {
namespace {

constexpr double kMostLeftOut = CountedBlock::kMost - 1;

uint64_t CountAtLeast(std::span<const uint8_t> counts, uint32_t least) {
  uint64_t count = 0;
  MatchCounts<uint8_t>(
    counts, least, CountedBlock::kMost,
    [&](size_t, uint64_t matched) { count += std::popcount(matched); });
  return count;
}

}  // namespace

FrequentValues::FrequentValues(duckdb::ClientContext& context, uint64_t limit,
                               uint64_t minimum, uint64_t blocks,
                               uint64_t counted, uint64_t plain,
                               uint64_t bytes, uint32_t workers)
  : _limit{limit},
    _minimum{minimum},
    _expected_blocks{blocks},
    _counted{counted},
    _plain{plain},
    _context{context},
    _memory{duckdb::TemporaryMemoryManager::Get(context).Register(context)},
    _allocator{duckdb::BufferAllocator::Get(context)},
    _least_listed{std::max<uint64_t>(2, blocks / 4)} {
  for (uint32_t worker = 0; worker != workers; ++worker) {
    _workers.emplace_back(_allocator);
  }
  auto values = blocks * std::max<uint64_t>(2 * limit, kFewValues);
  const auto share =
    duckdb::TemporaryMemoryManager::Get(context).GetMemoryLimit(context) /
    kMemoryShares;
  if (const double memory = (kMemoryShares - 1) * share; bytes > memory) {
    _share_in_memory = memory / bytes;
    _room_for_all = share / 2;
    values = _room_for_all / sizeof(CountedValue);
  }
  Reserve(values / kMostPerSlot);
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
  _slots = _allocator.Allocate(slots * sizeof(Slot));
  std::uninitialized_value_construct_n(reinterpret_cast<Slot*>(_slots.get()),
                                       slots);
  for (auto& worker : _workers) {
    for (auto* value : worker.values) {
      auto& slot = SlotOf(value->hash);
      value->next = slot.load(std::memory_order_relaxed);
      slot.store(value, std::memory_order_relaxed);
    }
  }
}

void FrequentValues::Add(Worker& worker, duckdb::string_t value,
                         uint64_t count) {
  const auto hash = duckdb::Hash(value);
  auto& slot = SlotOf(hash);
  auto* first = slot.load(std::memory_order_acquire);
  const CountedValue* searched = nullptr;
  CountedValue* added = nullptr;
  for (;;) {
    for (auto* known = first; known != searched; known = known->next) {
      if (known->hash == hash && known->value == value) {
        const auto before =
          known->count.fetch_add(count, std::memory_order_relaxed);
        if (before < _least_listed && before + count >= _least_listed) {
          List(worker, known);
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
      worker.text_bytes += value.GetSize();
      if (count >= _least_listed) {
        List(worker, added);
      }
      return;
    }
  }
}

void FrequentValues::CheckRoom(Worker& worker, uint64_t added) {
  const auto own = worker.arena.AllocationSize();
  const auto grown = own - std::exchange(worker.bytes, own);
  if (added == 0 && grown == 0) {
    return;
  }
  const auto values =
    _values.fetch_add(added, std::memory_order_relaxed) + added;
  const auto bytes = _bytes.fetch_add(grown, std::memory_order_relaxed) + grown;
  if (bytes > _room_for_all &&
      _share_in_memory.load(std::memory_order_relaxed) < 1) {
    _share_in_memory.store(1, std::memory_order_relaxed);
  }
  if (values > kMostPerSlot << (64 - _shift) || !HasRoom(bytes)) {
    _gives_up.store(true, std::memory_order_relaxed);
    ReserveUsed();
  }
}

bool FrequentValues::HasRoom(uint64_t bytes) {
  if (bytes <= _memory->GetReservation()) {
    return true;
  }
  auto& manager = duckdb::TemporaryMemoryManager::Get(_context);
  return kMemoryShares * bytes <= manager.GetMemoryLimit(_context) &&
         _memory->RaiseReservation(_context, bytes);
}

void FrequentValues::ReserveUsed() {
  _memory->SetRemainingSizeAndUpdateReservation(_context,
                                                std::max<uint64_t>(_bytes, 1));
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

bool FrequentValues::AddBlock(uint32_t worker, uint64_t passed, uint32_t seg,
                              uint32_t block,
                              const duckdb::TableFilter* filter,
                              std::span<const uint32_t> counts,
                              EntryList& chosen) {
  SDB_ASSERT(counts.size() % kCountsAlignment == 0);
  auto& own = _workers[worker];
  const std::span packed{own.arena.Allocate(counts.size()), counts.size()};
  uint32_t rows = 0;
  uint32_t values = 0;
  for (size_t entry = 0; entry != counts.size(); ++entry) {
    rows += counts[entry];
    values += counts[entry] != 0;
    packed[entry] = std::min(counts[entry], CountedBlock::kMost);
  }
  own.rows += rows;
  const auto added = _added_blocks.fetch_add(1, std::memory_order_relaxed) + 1;
  passed += _passed_blocks.fetch_add(passed, std::memory_order_relaxed);
  const auto in_memory = _share_in_memory.load(std::memory_order_relaxed);
  if (values <= kFewValues || GivesUp() ||
      (in_memory < 1 && added > in_memory * passed)) {
    ListEntries<uint8_t>(packed, chosen, 1);
    own.arena.ShrinkHead(counts.size());
    return false;
  }
  const auto least = LeastChosen(packed, values);
  ListEntries<uint8_t>(packed, chosen, least);
  own.blocks.push_back({
    .seg = seg,
    .block = block,
    .filter = filter,
    .counts = packed,
    .weight = std::sqrt(values),
    .values = values,
    .least_added = least,
  });
  CheckRoom(own, 0);
  return true;
}

uint32_t FrequentValues::LeastChosen(std::span<const uint8_t> counts,
                                     uint32_t values) const {
  if (_limit == 0 || !Chooses(_limit, values)) {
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
  irs::ordering::BestValues<uint64_t> largest{_limit};
  for (const auto& worker : _workers) {
    for (const auto* value : worker.listed) {
      largest.Add(value->count.load(std::memory_order_relaxed));
    }
  }
  const auto* least = largest.Worst();
  return least ? *least : 0;
}

void FrequentValues::ListFrom(uint64_t least) {
  if (least <= _least_listed) {
    return;
  }
  _least_listed = least;
  for (auto& worker : _workers) {
    std::erase_if(worker.listed, [&](const CountedValue* value) {
      return value->count.load(std::memory_order_relaxed) < least;
    });
  }
}

void FrequentValues::ListCandidates(uint64_t least) {
  _candidates.clear();
  for (const auto& worker : _workers) {
    for (auto* value : least < _least_listed ? worker.values : worker.listed) {
      if (value->count.load(std::memory_order_relaxed) >= least) {
        _candidates.push_back(value);
      }
    }
  }
}

double FrequentValues::ShareAdded(double left_out_per_weight) const {
  static constexpr size_t kSampledBlocks = 16;
  const auto step = std::max<size_t>(1, _blocks.size() / kSampledBlocks);
  uint64_t values = 0;
  double added = 0;
  for (size_t i = 0; i < _blocks.size(); i += step) {
    const auto& block = _blocks[i];
    const auto left_out =
      std::min(left_out_per_weight * block.weight, kMostLeftOut);
    const auto whole = static_cast<uint32_t>(left_out);
    values += block.values;
    added += std::lerp(CountAtLeast(block.counts, whole + 1),
                       CountAtLeast(block.counts, whole + 2), left_out - whole);
  }
  return added / static_cast<double>(values);
}

bool FrequentValues::SetThresholds() {
  double rows = 0;
  double text_bytes = 0;
  for (const auto& worker : _workers) {
    rows += worker.rows;
    text_bytes += worker.text_bytes;
    _blocks.insert(_blocks.end(), worker.blocks.begin(), worker.blocks.end());
  }
  double weight = 0;
  double values = 0;
  for (const auto& block : _blocks) {
    weight += block.weight;
    values += block.values;
  }
  const uint64_t least = GivesUp() ? 0 : LeastToWin();
  double per_weight = 0;
  double added = 0;
  if (!_blocks.empty()) {
    per_weight = 2.0 / 3.0 * static_cast<double>(least) / weight;
    added = values * ShareAdded(per_weight);
  }
  const bool adds_most = 4 * added > values;
  added += _plain * rows / _counted;
  const auto text_size = text_bytes / std::max<double>(_values, 1);
  if (least == 0 || adds_most ||
      !HasRoom(_bytes + static_cast<uint64_t>(
                          added * (sizeof(CountedValue) + text_size)))) {
    ReserveUsed();
    ListCandidates(0);
    return false;
  }
  double left = 0;
  uint64_t left_out = 0;
  for (auto& block : _blocks) {
    left += per_weight * block.weight;
    block.threshold = static_cast<uint32_t>(std::min(left, kMostLeftOut)) + 1;
    left -= block.threshold - 1;
    left_out += std::min(block.least_added, block.threshold) - 1;
  }
  ListFrom(least - std::min(least, left_out));
  Reserve(static_cast<uint64_t>(added / 2));
  return true;
}

void FrequentValues::ListFrequent(CountedBlock& block,
                                  EntryList& entries) const {
  const auto added = block.least_added;
  block.least_added = std::min(added, block.threshold);
  ListEntries<uint8_t>(block.counts, entries, block.least_added, added - 1);
}

bool FrequentValues::FindCandidates() {
  ReserveUsed();
  if (GivesUp()) {
    ListCandidates(0);
    return false;
  }
  uint64_t left_out = 0;
  for (const auto& block : _blocks) {
    left_out += block.least_added - 1;
  }
  _unsearched = left_out;
  _least = LeastToWin();
  ListCandidates(_least - std::min(_least, left_out));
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
