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

#include "iresearch/utils/frequent_items.hpp"

#include <absl/algorithm/container.h>
#include <absl/container/fixed_array.h>

#include <cstring>
#include <vector>

namespace irs {

void FrequentItems::Admit(uint64_t id, uint64_t weight,
                          const duckdb::string_t& text,
                          duckdb::ArenaAllocator& arena) {
  SDB_ASSERT(!Empty() && !Contains(id));
  if (_size == _capacity) {
    MakeRoom(arena);
    if (!Exact() && TryAddToTail(id, weight)) {
      return;
    }
  }
  const auto before = Exact() ? 0 : TailCount(CellOf(id));
  Append(id, before + weight, text, arena);
}

void FrequentItems::Merge(const FrequentItems& other, bool take,
                          duckdb::ArenaAllocator& arena) {
  SDB_ASSERT(!other.Empty());
  if (Empty()) {
    *this = take ? other : other.Clone(arena);
    return;
  }
  SDB_ASSERT(_limit == other._limit && _has_text == other._has_text);
  const auto start_from_other =
    Exact() && (!other.Exact() || (take && other._size > _size));
  if (start_from_other) {
    const auto items = *this;
    *this = take ? other : other.Clone(arena);
    AddItems(items, arena);
  } else if (other.Exact()) {
    AddItems(other, arena);
  } else {
    MergeTails(other, arena);
  }
}

void FrequentItems::Restore(uint64_t id, uint64_t count,
                            const duckdb::string_t& text,
                            duckdb::ArenaAllocator& arena) {
  SDB_ASSERT(_size < CountersFor(_limit) && !Contains(id));
  if (_size == _capacity) {
    MakeRoom(arena);
  }
  Append(id, count, text, arena);
}

void FrequentItems::RestoreTail(std::span<const uint64_t> counts,
                                duckdb::ArenaAllocator& arena) {
  SDB_ASSERT(_capacity == 0 && counts.size() == CellsFor(_limit));
  Reserve(CountersFor(_limit), arena);
  AllocateTail(arena);
  _threshold = *absl::c_max_element(counts);
  absl::c_transform(counts, _tail, [](uint64_t count) {
    return static_cast<uint32_t>(std::min<uint64_t>(count, kFullCell));
  });
}

FrequentItems::Cut FrequentItems::CutOf(std::span<uint64_t> counts,
                                        size_t kept) noexcept {
  SDB_ASSERT(kept < counts.size());
  const auto largest_dropped = counts.end() - static_cast<ptrdiff_t>(kept) - 1;
  absl::c_nth_element(counts, largest_dropped);
  const std::span above{largest_dropped + 1, counts.end()};
  return {.count = *largest_dropped,
          .equal = static_cast<size_t>(absl::c_count(above, *largest_dropped))};
}

void FrequentItems::Append(uint64_t id, uint64_t count,
                           const duckdb::string_t& text,
                           duckdb::ArenaAllocator& arena) {
  SDB_ASSERT(_size < _capacity);
  if (_has_text) {
    Texts()[_size] = Keep(text, arena);
  }
  Ids()[_size] = id;
  Counts()[_size] = count;
  Link(_size);
  ++_size;
}

duckdb::string_t FrequentItems::Keep(const duckdb::string_t& text,
                                     duckdb::ArenaAllocator& arena) {
  if (text.IsInlined()) {
    return text;
  }
  const auto size = static_cast<uint32_t>(text.GetSize());
  if (size > _heap_capacity - _heap_size) {
    const auto capacity =
      std::bit_ceil(std::max(_heap_size + size, kFirstHeap));
    auto* const heap = reinterpret_cast<char*>(arena.ReallocateAligned(
      reinterpret_cast<duckdb::data_ptr_t>(_heap), _heap_capacity, capacity));
    MoveTexts(heap);
    _heap_capacity = capacity;
  }
  std::memcpy(_heap + _heap_size, text.GetData(), size);
  const duckdb::string_t kept{_heap + _heap_size, size};
  _heap_size += size;
  return kept;
}

void FrequentItems::MoveTexts(char* heap) noexcept {
  if (heap != _heap) {
    for (auto& text : std::span{Texts(), _size}) {
      if (!text.IsInlined()) {
        text.SetPointer(heap + (text.GetPointer() - _heap));
      }
    }
  }
  _heap = heap;
}

void FrequentItems::Link(uint32_t at) const noexcept {
  if (_capacity <= kScanned) {
    return;
  }
  const auto id = Ids()[at];
  const auto mask = (2 * _capacity) - 1;
  auto* const slots = Slots();
  auto slot = SlotOf(id);
  while (slots[slot] != 0) {
    slot = (slot + 1) & mask;
  }
  slots[slot] = TagOf(id) | (at + 1);
}

void FrequentItems::LinkAll() const noexcept {
  if (_capacity <= kScanned) {
    return;
  }
  std::memset(Slots(), 0, SlotCount() * sizeof(uint32_t));
  for (uint32_t at = 0; at != _size; ++at) {
    Link(at);
  }
}

void FrequentItems::Drop(Cut& cut) noexcept {
  SDB_ASSERT(!Exact());
  auto* const ids = Ids();
  auto* const counts = Counts();
  auto* const texts = _has_text ? Texts() : nullptr;
  uint32_t kept = 0;
  size_t heap_size = 0;
  for (uint32_t at = 0; at != _size; ++at) {
    if (!cut.Keeps(counts[at])) {
      AddToTail(ids[at], counts[at]);
      continue;
    }
    ids[kept] = ids[at];
    counts[kept] = counts[at];
    if (texts) {
      auto text = texts[at];
      if (!text.IsInlined()) {
        auto* const moved = _heap + heap_size;
        std::memmove(moved, text.GetPointer(), text.GetSize());
        text.SetPointer(moved);
        heap_size += text.GetSize();
      }
      texts[kept] = text;
    }
    ++kept;
  }
  _size = kept;
  _heap_size = heap_size;
  _threshold = std::max(_threshold, cut.count);
  LinkAll();
}

void FrequentItems::Reserve(uint32_t capacity, duckdb::ArenaAllocator& arena) {
  SDB_ASSERT(std::has_single_bit(capacity) && capacity > _capacity);
  auto grown = *this;
  grown._capacity = capacity;
  grown._memory = arena.AllocateAligned(grown.MemorySize());
  if (_size != 0) {
    std::memcpy(grown.Ids(), Ids(), _size * sizeof(uint64_t));
    std::memcpy(grown.Counts(), Counts(), _size * sizeof(uint64_t));
    if (_has_text) {
      std::memcpy(static_cast<void*>(grown.Texts()), Texts(),
                  _size * sizeof(duckdb::string_t));
    }
  }
  grown.LinkAll();
  *this = grown;
}

void FrequentItems::AllocateTail(duckdb::ArenaAllocator& arena) {
  SDB_ASSERT(Exact() && _capacity == CountersFor(_limit));
  const auto size = size_t{CellsFor(_limit)} * sizeof(uint32_t);
  _tail = reinterpret_cast<uint32_t*>(arena.AllocateAligned(size));
  std::memset(_tail, 0, size);
}

void FrequentItems::MakeRoom(duckdb::ArenaAllocator& arena) {
  SDB_ASSERT(_size == _capacity);
  const auto counters = CountersFor(_limit);
  if (_capacity != counters) {
    Reserve(_capacity == 0 ? kScanned : std::min(counters, kGrowth * _capacity),
            arena);
    return;
  }
  if (Exact()) {
    AllocateTail(arena);
  }
  absl::FixedArray<uint64_t, 1024> counts(Counts(), Counts() + _size);
  auto cut = CutOf({counts.data(), counts.size()}, _capacity / 2);
  Drop(cut);
}

FrequentItems FrequentItems::Clone(duckdb::ArenaAllocator& arena) const {
  auto clone = *this;
  if (_capacity != 0) {
    clone._memory = arena.AllocateAligned(MemorySize());
    std::memcpy(clone._memory, _memory, MemorySize());
  }
  if (!Exact()) {
    const auto size = TailSize() * sizeof(uint32_t);
    clone._tail = reinterpret_cast<uint32_t*>(arena.AllocateAligned(size));
    std::memcpy(clone._tail, _tail, size);
  }
  if (_heap_size != 0) {
    auto* const heap =
      reinterpret_cast<char*>(arena.AllocateAligned(_heap_size));
    std::memcpy(heap, _heap, _heap_size);
    clone.MoveTexts(heap);
    clone._heap_capacity = _heap_size;
  } else {
    clone._heap = nullptr;
    clone._heap_capacity = 0;
  }
  return clone;
}

void FrequentItems::AddItems(const FrequentItems& other,
                             duckdb::ArenaAllocator& arena) {
  SDB_ASSERT(other.Exact());
  for (uint32_t at = 0; at != other._size; ++at) {
    if (!TryAdd(other.Id(at), other.Count(at))) {
      Admit(other.Id(at), other.Count(at),
            _has_text ? other.Text(at) : duckdb::string_t{uint32_t{0}}, arena);
    }
  }
}

void FrequentItems::MergeTails(const FrequentItems& other,
                               duckdb::ArenaAllocator& arena) {
  SDB_ASSERT(!Exact() && !other.Exact() && _capacity == other._capacity);
  struct Added {
    uint32_t at;
    uint64_t count;
  };
  std::vector<Added> added;
  for (uint32_t at = 0; at != other._size; ++at) {
    const auto id = other.Id(at);
    if (!Contains(id)) {
      added.push_back({at, other.Count(at) + TailCount(CellOf(id))});
    }
  }
  std::vector<uint64_t> counts;
  counts.reserve(_size + added.size());
  for (uint32_t at = 0; at != _size; ++at) {
    Counts()[at] += other.UpperBound(Id(at));
    counts.push_back(Count(at));
  }
  uint64_t threshold = 0;
  for (uint32_t cell = 0; cell != TailSize(); ++cell) {
    const auto count = TailCount(cell) + other.TailCount(cell);
    threshold = std::max(threshold, count);
    _tail[cell] = static_cast<uint32_t>(std::min<uint64_t>(count, kFullCell));
  }
  _threshold = threshold;

  Cut cut{.count = 0, .equal = 0};
  if (_size + added.size() > _capacity) {
    for (const auto& item : added) {
      counts.push_back(item.count);
    }
    cut = CutOf(counts, _capacity);
    Drop(cut);
  }
  for (const auto& item : added) {
    const auto id = other.Id(item.at);
    if (cut.Keeps(item.count)) {
      Append(id, item.count,
             _has_text ? other.Text(item.at) : duckdb::string_t{uint32_t{0}},
             arena);
    } else {
      AddToTail(id, item.count);
    }
  }
}

}  // namespace irs
