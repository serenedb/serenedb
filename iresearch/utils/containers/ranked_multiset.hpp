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
/// Copyright holder is SereneDB GmbH
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <limits>
#include <memory>
#include <span>
#include <type_traits>
#include <vector>

#include "iresearch/utils/containers/free_memory.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/math/lower_bound.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/sort/keys.hpp"
#include "iresearch/utils/sort/ordered_words.hpp"
#include "iresearch/utils/sort/radix_sort.hpp"
#include "iresearch/utils/sort/unstable_sort.hpp"

namespace irs {

template<typename T, typename Less, size_t BlockBytes = 1024>
class RankedMultiset {
  static_assert(std::is_trivially_copyable_v<T>);

 public:
  static constexpr size_t kBlockCapacity =
    std::max<size_t>(64, BlockBytes / sizeof(T));

  explicit RankedMultiset(Less less = {}) : _less{less} {}

  size_t Size() const noexcept { return _size; }

  void Clear() {
    containers::ReserveMore(_spare, _blocks.size());
    for (auto& block : _blocks) {
      block->size = 0;
      _spare.push_back(std::move(block));
    }
    _blocks.clear();
    _maxes.clear();
    _tree.clear();
    _top = 0;
    _size = 0;
  }

  void Insert(const T& value) {
    if (_blocks.empty()) {
      _blocks.push_back(TakeBlock());
      _maxes.push_back(value);
      _blocks[0]->values[0] = value;
      _blocks[0]->size = 1;
      RebuildTree();
      _size = 1;
      return;
    }
    auto b = std::min(FindBlock(value), _blocks.size() - 1);
    if (_blocks[b]->size == kBlockCapacity) {
      Split(b);
      b += _less(_maxes[b], value);
    }
    auto& block = *_blocks[b];
    const auto pos = LowerBound(block, value);
    std::memmove(block.values + pos + 1, block.values + pos,
                 (block.size - pos) * sizeof(T));
    block.values[pos] = value;
    if (pos == block.size) {
      _maxes[b] = value;
    }
    ++block.size;
    Add(b, 1);
    ++_size;
  }

  void Stage(const T& value) { _staged.push_back(value); }

  void Load() {
    if constexpr (std::is_integral_v<T> && std::is_same_v<Less, std::less<>>) {
      ordering::RadixSortInPlace(
        std::span{_staged},
        ordering::OneWord{[](T value) { return OrderedWord<0>(value); }});
    } else {
      ordering::UnstableSort(std::span{_staged}, _less);
    }
    Clear();
    const auto count = _staged.size();
    const auto blocks = (count + kLoadFill - 1) / kLoadFill;
    _blocks.reserve(blocks);
    _maxes.reserve(blocks);
    for (size_t b = 0, begin = 0; b != blocks; ++b) {
      const auto end = (b + 1) * count / blocks;
      auto block = TakeBlock();
      block->size = end - begin;
      std::memcpy(block->values, _staged.data() + begin,
                  block->size * sizeof(T));
      _maxes.push_back(_staged[end - 1]);
      _blocks.push_back(std::move(block));
      begin = end;
    }
    _size = count;
    RebuildTree();
    if (_staged.capacity() > 16 * kBlockCapacity) {
      containers::FreeMemory(_staged);
    } else {
      _staged.clear();
    }
  }

  T Erase(const T& value) {
    const auto b = FindBlock(value);
    SDB_ASSERT(b < _blocks.size());
    auto& block = *_blocks[b];
    const auto pos = LowerBound(block, value);
    SDB_ASSERT(pos < block.size && !_less(value, block.values[pos]));
    const T erased = block.values[pos];
    --block.size;
    std::memmove(block.values + pos, block.values + pos + 1,
                 (block.size - pos) * sizeof(T));
    --_size;
    if (block.size < kBlockCapacity / 4 && _blocks.size() > 1) {
      Rebalance(b);
    } else if (block.size == 0) {
      Clear();
    } else {
      if (pos == block.size) {
        _maxes[b] = block.values[block.size - 1];
      }
      Add(b, std::numeric_limits<size_t>::max());
    }
    return erased;
  }

  const T& Select(const size_t rank) const {
    const auto [b, pos] = Find(rank);
    return _blocks[b]->values[pos];
  }

  std::array<T, 2> SelectWithNext(const size_t rank) const {
    SDB_ASSERT(rank + 1 < _size);
    const auto [b, pos] = Find(rank);
    const auto& block = *_blocks[b];
    return {
      block.values[pos],
      pos + 1 < block.size ? block.values[pos + 1] : _blocks[b + 1]->values[0],
    };
  }

 private:
  static constexpr size_t kLoadFill = kBlockCapacity * 3 / 4;

  struct Block {
    uint32_t size;
    T values[kBlockCapacity];
  };

  struct Position {
    size_t block;
    size_t pos;
  };

  Position Find(size_t rank) const {
    SDB_ASSERT(rank < _size);
    size_t b = 0;
    for (auto step = _top; step != 0; step /= 2) {
      const auto count = _tree[b + step];
      const bool right = __builtin_unpredictable(count <= rank);
      b = right ? b + step : b;
      rank -= right ? count : 0;
    }
    return {.block = b, .pos = rank};
  }

  size_t LowerBound(const T* values, size_t size, const T& value) const {
    const auto less = [&](const T& item) { return _less(item, value); };
    if constexpr (sizeof(T) <= sizeof(uint64_t)) {
      return BranchlessPartitionPoint(values, size, less) - values;
    } else {
      return PartitionPoint(values, size, less) - values;
    }
  }

  size_t FindBlock(const T& value) const {
    return LowerBound(_maxes.data(), _maxes.size(), value);
  }

  size_t LowerBound(const Block& block, const T& value) const {
    return LowerBound(block.values, block.size, value);
  }

  std::unique_ptr<Block> TakeBlock() {
    if (_spare.empty()) {
      return std::make_unique_for_overwrite<Block>();
    }
    auto block = std::move(_spare.back());
    _spare.pop_back();
    return block;
  }

  void Split(size_t b) {
    auto& block = *_blocks[b];
    auto upper = TakeBlock();
    constexpr auto kHalf = kBlockCapacity / 2;
    std::memcpy(upper->values, block.values + kHalf,
                (kBlockCapacity - kHalf) * sizeof(T));
    upper->size = kBlockCapacity - kHalf;
    block.size = kHalf;
    _blocks.insert(_blocks.begin() + b + 1, std::move(upper));
    _maxes.insert(_maxes.begin() + b, block.values[kHalf - 1]);
    RebuildTree();
  }

  void Rebalance(size_t b) {
    const auto left = b == 0 ? 0 : b - 1;
    auto& lhs = *_blocks[left];
    auto& rhs = *_blocks[left + 1];
    const size_t total = lhs.size + rhs.size;
    if (total <= kBlockCapacity * 3 / 4) {
      std::memcpy(lhs.values + lhs.size, rhs.values, rhs.size * sizeof(T));
      lhs.size = total;
      rhs.size = 0;
      _spare.push_back(std::move(_blocks[left + 1]));
      _blocks.erase(_blocks.begin() + left + 1);
      _maxes.erase(_maxes.begin() + left + 1);
      _maxes[left] = lhs.values[total - 1];
    } else {
      const auto target = total / 2;
      if (lhs.size < target) {
        const auto moved = target - lhs.size;
        std::memcpy(lhs.values + lhs.size, rhs.values, moved * sizeof(T));
        std::memmove(rhs.values, rhs.values + moved,
                     (rhs.size - moved) * sizeof(T));
        rhs.size -= moved;
      } else {
        const auto moved = lhs.size - target;
        std::memmove(rhs.values + moved, rhs.values, rhs.size * sizeof(T));
        std::memcpy(rhs.values, lhs.values + target, moved * sizeof(T));
        rhs.size += moved;
      }
      lhs.size = target;
      _maxes[left] = lhs.values[target - 1];
      _maxes[left + 1] = rhs.values[rhs.size - 1];
    }
    RebuildTree();
  }

  void RebuildTree() {
    const auto count = _blocks.size();
    _top = std::bit_floor(count);
    const auto slots = 2 * _top;
    _tree.resize(slots);
    for (size_t i = 1; i <= count; ++i) {
      _tree[i] = _blocks[i - 1]->size;
    }
    for (size_t i = count + 1; i < slots; ++i) {
      _tree[i] = std::numeric_limits<size_t>::max();
    }
    for (size_t i = 1; i <= count; ++i) {
      const auto parent = i + (i & (~i + 1));
      if (parent <= count) {
        _tree[parent] += _tree[i];
      }
    }
  }

  void Add(size_t b, size_t delta) {
    const auto count = _blocks.size();
    for (auto i = b + 1; i <= count; i += i & (~i + 1)) {
      _tree[i] += delta;
    }
  }

  std::vector<std::unique_ptr<Block>> _blocks;
  std::vector<T> _maxes;
  ScratchVector<size_t> _tree;
  std::vector<std::unique_ptr<Block>> _spare;
  std::vector<T> _staged;
  size_t _top = 0;
  size_t _size = 0;
  [[no_unique_address]] Less _less;
};

}  // namespace irs
