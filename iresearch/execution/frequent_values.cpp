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

#include "iresearch/execution/frequent_values.hpp"

#include <absl/algorithm/container.h>

#include <bit>
#include <cmath>

#include "iresearch/common/vector_size.hpp"
#include "iresearch/formats/column/codecs/dictionary_block.hpp"
#include "iresearch/search/detail/top_k_heap.hpp"
#include "iresearch/storage/buffer_manager.hpp"

namespace duckdb {

static idx_t CountAtLeast(const std::span<const uint8_t> counts,
                          const uint32_t least) {
  idx_t count = 0;
  irs::codecs::MatchCounts<uint8_t>(counts, uint8_t(least),
                                    CountedBlock::MAXIMUM,
                                    [&](idx_t, const uint32_t matched) {
                                      count += idx_t(std::popcount(matched));
                                    });
  return count;
}

FrequentValues::FrequentValues(ClientContext& context, const idx_t limit_p,
                               const uint64_t minimum_p, const idx_t values,
                               const idx_t worker_count)
  : limit(limit_p),
    minimum(minimum_p),
    memory(TemporaryMemoryManager::Get(context).Register(context)),
    share(memory->GetReservation() / worker_count) {
  for (idx_t i = 0; i < worker_count; i++) {
    workers.push_back(std::make_unique<Worker>(BufferAllocator::Get(context)));
  }
  Reserve(values);
}

void FrequentValues::Reserve(const idx_t values) {
  const auto slots = std::bit_ceil(
    std::max<idx_t>(values / VALUES_PER_SLOT, STANDARD_VECTOR_SIZE));
  const auto new_shift = 64 - idx_t(std::countr_zero(slots));
  if (buckets && new_shift >= shift) {
    return;
  }
  shift = new_shift;
  buckets = std::make_unique<std::atomic<CountedValue*>[]>(slots);
  for (auto& worker : workers) {
    for (auto value : worker->values) {
      auto& bucket = buckets[value->hash >> shift];
      value->next = bucket.load(std::memory_order_relaxed);
      bucket.store(value, std::memory_order_relaxed);
    }
  }
}

void FrequentValues::Add(Worker& worker, const string_t value,
                         const uint64_t count) {
  const auto hash = Hash(value);
  auto& bucket = buckets[hash >> shift];
  auto head = bucket.load(std::memory_order_acquire);
  const CountedValue* searched = nullptr;
  CountedValue* added = nullptr;
  for (;;) {
    for (auto known = head; known != searched; known = known->next) {
      if (known->hash == hash && known->value == value) {
        known->count.fetch_add(count, std::memory_order_relaxed);
        return;
      }
    }
    searched = head;
    if (!added) {
      added = worker.arena.Make<CountedValue>(
        head, hash, worker.arena.CopyString(value), count);
    }
    added->next = head;
    if (bucket.compare_exchange_weak(head, added, std::memory_order_release,
                                     std::memory_order_acquire)) {
      worker.values.push_back(added);
      return;
    }
  }
}

void FrequentValues::AddBlock(Worker& worker, const uint64_t source,
                              const std::span<const uint32_t> counts) {
  D_ASSERT(counts.size() % irs::codecs::kCountsAlignment == 0);
  const auto packed = worker.arena.Allocate(counts.size());
  auto& block =
    worker.blocks.emplace_back(CountedBlock{source, {packed, counts.size()}});
  uint32_t rows = 0;
  uint32_t values = 0;
  for (idx_t entry = 0; entry < counts.size(); entry++) {
    const auto count = counts[entry];
    rows += count;
    values += count != 0;
    packed[entry] = uint8_t(std::min(count, CountedBlock::MAXIMUM));
  }
  block.values = values;
  block.weight = std::sqrt(double(rows));
  block.added = values <= FEW_VALUES ? 1 : KthLargest(block);
  irs::codecs::ListEntries<uint8_t>(block.counts, uint8_t(block.added),
                                    CountedBlock::MAXIMUM, worker.entries);
  if (values <= FEW_VALUES) {
    worker.blocks.pop_back();
    worker.arena.ShrinkHead(counts.size());
  }
}

uint32_t FrequentValues::KthLargest(const CountedBlock& block) const {
  if (limit == 0 || block.values < VALUES_PER_PICK * limit) {
    return CountedBlock::MAXIMUM;
  }
  uint32_t kth = 1;
  for (uint32_t above = CountedBlock::MAXIMUM + 1; above - kth > 1;) {
    const auto middle = (kth + above) / 2;
    (CountAtLeast(block.counts, middle) >= limit ? kth : above) = middle;
  }
  return kth + uint32_t(kth != CountedBlock::MAXIMUM &&
                        CountAtLeast(block.counts, kth) > 2 * limit);
}

uint64_t FrequentValues::Floor() const {
  if (limit == 0) {
    return minimum;
  }
  irs::TopKHeap<uint64_t> largest(limit);
  for (auto& worker : workers) {
    for (const auto value : worker->values) {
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

void FrequentValues::ListCandidates(const uint64_t floor) {
  candidates.clear();
  for (auto& worker : workers) {
    for (auto value : worker->values) {
      if (value->count.load(std::memory_order_relaxed) + missed >= floor) {
        candidates.push_back(value);
      }
    }
  }
}

bool FrequentValues::Cut() {
  static constexpr idx_t SAMPLED_BLOCKS = 16;
  double weight = 0;
  idx_t all_values = 0;
  for (auto& worker : workers) {
    blocks.insert(blocks.end(), worker->blocks.begin(), worker->blocks.end());
  }
  absl::c_sort(blocks, [](const CountedBlock& l, const CountedBlock& r) {
    return l.source < r.source;
  });
  for (auto& block : blocks) {
    weight += block.weight;
    all_values += block.values;
  }
  const auto floor = full ? 0 : Floor();
  if (floor > missed && weight != 0) {
    scale = 2.0 / 3.0 * double(floor - missed) / weight;
    idx_t sampled = 0;
    idx_t picked = 0;
    for (idx_t i = 0; i < blocks.size();
         i += std::max<idx_t>(1, blocks.size() / SAMPLED_BLOCKS)) {
      sampled += blocks[i].values;
      picked += CountAtLeast(blocks[i].counts, LeastFrequent(blocks[i]));
    }
    if (4 * picked <= sampled) {
      Reserve(idx_t(double(all_values) * double(picked) / double(sampled)));
      return true;
    }
  }
  ListCandidates(0);
  return false;
}

void FrequentValues::PickFrequent(Worker& worker, CountedBlock& block) const {
  const auto below = block.added;
  block.added = std::min(below, LeastFrequent(block));
  irs::codecs::ListEntries<uint8_t>(block.counts, uint8_t(block.added),
                                    uint8_t(below - 1), worker.entries);
}

bool FrequentValues::FindCandidates() {
  idx_t all_values = 0;
  uint64_t below = 0;
  for (auto& block : blocks) {
    below += block.added - 1;
    all_values += block.values;
  }
  missed += below;
  ListCandidates(Floor());
  if (full || candidates.size() * blocks.size() > all_values) {
    ListCandidates(0);
    return false;
  }
  absl::c_sort(candidates, [](const CountedValue* l, const CountedValue* r) {
    return l->value < r->value;
  });
  for (const auto candidate : candidates) {
    candidate_values.push_back(candidate->value);
  }
  return true;
}

void FrequentValues::AddFound(const CountedBlock& block,
                              const uint32_t entries[]) {
  for (idx_t i = 0; i < candidates.size(); i++) {
    if (const auto count = block.counts[entries[i]];
        entries[i] != 0 && count < block.added) {
      candidates[i]->count.fetch_add(count, std::memory_order_relaxed);
    }
  }
}

}  // namespace duckdb
